#include "ddl_forwarder.h"
#include "tablet.h"
#include "tablet_impl.h"

#include <ydb/core/engine/minikql/flat_local_tx_factory.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_intent.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_recorder.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/algorithm.h>

#include <iterator>
#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_PROXY

namespace NKikimr::NDdlGateway {

using namespace NActors;

namespace {

constexpr TDuration WaitingDdlTimeout = TDuration::Seconds(30);

}

TDdlGateway::TDdlGateway(const TActorId& tablet, TTabletStorageInfo* info)
    : TTabletActor(&TThis::StateInit)
    , TTabletExecutedFlat(info, tablet, new NMiniKQL::TMiniKQLFactory)
{
}

STFUNC(TDdlGateway::StateInit) {
    StateInitImpl(ev, SelfId());
}

STFUNC(TDdlGateway::StateWork) {
    switch (ev->GetTypeRewrite()) {
        hFunc(TEvDdlGateway::TEvForwardDdl, Handle);
        hFunc(TEvents::TEvGone, Handle);
        HFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
        HFunc(TEvTxProxySchemeCache::TEvWatchNotifyDeleted, Handle);
        IgnoreFunc(TEvTxProxySchemeCache::TEvWatchNotifyUpdated);
        IgnoreFunc(TEvTxProxySchemeCache::TEvWatchNotifyUnavailable);
        hFunc(TEvDdlJournal::TEvRetrySearch, Handle);
        HFunc(TEvDdlJournal::TEvSaveIntent, Handle);
        hFunc(TEvDdlJournal::TEvDdlAccepted, Handle);
        HFunc(TEvDdlJournal::TEvDdlFinished, Handle);
        hFunc(TEvDdlJournal::TEvWaitingDdlExpired, Handle);
        hFunc(TEvDdlJournal::TEvDelayedDdlExpired, Handle);
        HFunc(TEvReadTxEvents, Handle);
        HFunc(TEvStartTxEventResync, Handle);
        hFunc(TEvReadResyncTxEvents, Handle);
        hFunc(TEvDdlJournal::TEvResyncListed, Handle);
        IgnoreFunc(TEvTabletPipe::TEvServerConnected);
        hFunc(TEvTabletPipe::TEvServerDisconnected, Handle);
        default:
            HandleDefaultEvents(ev, SelfId());
    }
}

void TDdlGateway::OnDetach(const TActorContext& ctx) {
    StopWork();
    Die(ctx);
}

void TDdlGateway::OnTabletDead(TEvTablet::TEvTabletDead::TPtr&, const TActorContext& ctx) {
    StopWork();
    Die(ctx);
}

void TDdlGateway::DefaultSignalTabletActive(const TActorContext&) {
}

void TDdlGateway::StartWork(
    THashMap<ui64, NKikimrDdlGateway::TDdlIntent> interruptedIntents,
    const TActorContext& ctx)
{
    Become(&TThis::StateWork);

    for (auto& [txId, intent] : interruptedIntents) {
        if (!intent.GetIsLongOperation()) {
            DdlQueue.Enqueue(txId, GetExclusivePaths(intent));
        }
        const ui64 schemeShardId = intent.GetSchemeShardId();
        TxIdToRecorder.emplace(txId, TRecorder{
            .SchemeShardId = schemeShardId,
            .ActorId = Register(CreateInterruptedDdlRecorder(SelfId(), txId, intent)),
            .SavedIntent = std::move(intent),
        });
    }

    for (const auto& [database, _] : DatabaseToSearch) {
        StartSearch(database);
    }
    for (const auto& [schemeShardId, _] : SchemeShardIdToJournal) {
        StartStaleTxEventsCleanup(schemeShardId, ctx);
    }
    SignalTabletActive(ctx);
}

void TDdlGateway::StopWork() {
    for (const auto& [forwarder, _] : ForwarderToPipeServer) {
        Send(forwarder, new TEvents::TEvPoison());
    }
    ForwarderToPipeServer.clear();
    PipeServerToForwarders.clear();

    for (const auto& [_, recorder] : TxIdToRecorder) {
        Send(recorder.ActorId, new TEvents::TEvPoison());
    }
    TxIdToRecorder.clear();

    for (const auto& [schemeShardId, _] : SchemeShardIdToJournal) {
        StopRecording(schemeShardId, EJournalState::Closed);
        CancelResync(schemeShardId);
    }
}

void TDdlGateway::Handle(TEvDdlGateway::TEvForwardDdl::TPtr& ev) {
    const ui64 previousSearchNumber = LastSearchNumber;
    if (TryExecuteDdl(ev, previousSearchNumber)) {
        return;
    }
    const ui64 delayedDdlId = ++LastDelayedDdlId;
    DelayedDdls.emplace(delayedDdlId, TDelayedDdl{std::move(ev), previousSearchNumber});
    Schedule(WaitingDdlTimeout, new TEvDdlJournal::TEvDelayedDdlExpired(delayedDdlId));
}

bool TDdlGateway::TryExecuteDdl(TEvDdlGateway::TEvForwardDdl::TPtr& ev, ui64 previousSearchNumber) {
    switch (GetJournalState(ev->Get()->Record.GetSchemeShardId())) {
        case EJournalState::Open:
            RecordDdl(std::move(ev));
            return true;
        case EJournalState::Opening:
            return false;
        case EJournalState::Closed:
        case EJournalState::Closing:
        case EJournalState::Cleaning:
            break;
    }

    bool isFound = true;
    for (const auto& database : FindSearchedDatabases(ev->Get()->Record)) {
        const auto& search = DatabaseToSearch.at(database);
        if (search.CompletedNumber > previousSearchNumber) {
            continue;
        }
        isFound = false;
        if (!search.IsRunning) {
            StartSearch(database);
        }
    }
    if (isFound) {
        ForwardDdl(std::move(ev));
    }
    return isFound;
}

void TDdlGateway::ExecuteDelayedDdls() {
    for (auto ddl = DelayedDdls.begin(); ddl != DelayedDdls.end();) {
        const bool isExecuted = TryExecuteDdl(ddl->second.Request, ddl->second.PreviousSearchNumber);
        ddl = isExecuted ? DelayedDdls.erase(ddl) : std::next(ddl);
    }
}

void TDdlGateway::ForwardDdl(TEvDdlGateway::TEvForwardDdl::TPtr ev) {
    const TActorId pipeServer = ev->Recipient;
    const TActorId forwarder = Register(CreateDdlForwarder(SelfId(), std::move(ev)));
    ForwarderToPipeServer.emplace(forwarder, pipeServer);
    PipeServerToForwarders[pipeServer].insert(forwarder);
}

void TDdlGateway::RecordDdl(TEvDdlGateway::TEvForwardDdl::TPtr ev) {
    const auto& request = ev->Get()->Record;
    const ui64 txId = GetDdlTxId(request);
    if (TxIdToWaitingDdl.contains(txId) || TxIdToRecorder.contains(txId)) {
        return ForwardDdl(std::move(ev));
    }

    auto intent = MakeDdlIntent(request, SchemeShardIdToJournal.at(request.GetSchemeShardId()).Database);
    if (intent.ChangesSize() == 0 && !intent.GetNeedsResync()) {
        YDB_LOG_WARN("DdlGateway does not record a DDL of this kind yet",
            {"tabletId", TabletID()},
            {"txId", txId},
            {"kind", static_cast<int>(request.GetDdlCase())});
        return ForwardDdl(std::move(ev));
    }

    const bool isReady = DdlQueue.Enqueue(txId, GetExclusivePaths(intent));
    TxIdToWaitingDdl.emplace(txId, TWaitingDdl{std::move(intent), std::move(ev)});
    if (isReady) {
        StartRecorder(txId);
    } else {
        Schedule(WaitingDdlTimeout, new TEvDdlJournal::TEvWaitingDdlExpired(txId));
    }
}

void TDdlGateway::StartRecorder(ui64 txId) {
    const auto waiting = TxIdToWaitingDdl.find(txId);
    auto ddl = std::move(waiting->second);
    TxIdToWaitingDdl.erase(waiting);
    const ui64 schemeShardId = ddl.Intent.GetSchemeShardId();
    TxIdToRecorder.emplace(txId, TRecorder{
        .SchemeShardId = schemeShardId,
        .ActorId = Register(CreateDdlRecorder(SelfId(), txId, std::move(ddl.Intent), std::move(ddl.Request))),
        .SavedIntent = {},
    });
}

void TDdlGateway::ReleaseDdlQueue(ui64 txId) {
    if (!DdlQueue.Contains(txId)) {
        return;
    }
    for (const ui64 nextTxId : DdlQueue.Release(txId)) {
        StartRecorder(nextTxId);
    }
}

void TDdlGateway::CancelWaitingDdl(ui64 txId) {
    TxIdToWaitingDdl.erase(txId);
    for (const ui64 nextTxId : DdlQueue.Cancel(txId)) {
        StartRecorder(nextTxId);
    }
}

void TDdlGateway::RejectDdl(const TEvDdlGateway::TEvForwardDdl::TPtr& ev) {
    Send(
        ev->Sender,
        new TEvDdlGateway::TEvSchemeShardUnavailable(ev->Get()->Record.GetSchemeShardId()),
        0,
        ev->Cookie);
}

void TDdlGateway::Handle(TEvDdlJournal::TEvDelayedDdlExpired::TPtr& ev) {
    const auto ddl = DelayedDdls.find(ev->Get()->DelayedDdlId);
    if (ddl != DelayedDdls.end()) {
        RejectDdl(ddl->second.Request);
        DelayedDdls.erase(ddl);
    }
}

void TDdlGateway::Handle(TEvDdlJournal::TEvWaitingDdlExpired::TPtr& ev) {
    const ui64 txId = ev->Get()->TxId;
    const auto waiting = TxIdToWaitingDdl.find(txId);
    if (waiting == TxIdToWaitingDdl.end()) {
        return;
    }
    RejectDdl(waiting->second.Request);
    CancelWaitingDdl(txId);
}

void TDdlGateway::Handle(TEvDdlJournal::TEvDdlAccepted::TPtr& ev) {
    ReleaseDdlQueue(ev->Get()->TxId);
}

void TDdlGateway::Handle(TEvents::TEvGone::TPtr& ev) {
    const auto forwarder = ForwarderToPipeServer.find(ev->Sender);
    if (forwarder == ForwarderToPipeServer.end()) {
        return;
    }

    const auto neighbours = PipeServerToForwarders.find(forwarder->second);
    neighbours->second.erase(ev->Sender);
    if (neighbours->second.empty()) {
        PipeServerToForwarders.erase(neighbours);
    }
    ForwarderToPipeServer.erase(forwarder);
}

void TDdlGateway::Handle(TEvTabletPipe::TEvServerDisconnected::TPtr& ev) {
    const TActorId pipeServer = ev->Get()->ServerId;
    for (auto& [_, journal] : SchemeShardIdToJournal) {
        if (journal.WaitingRead && journal.WaitingRead->Recipient == pipeServer) {
            journal.WaitingRead = {};
        }
    }
    for (const auto& [schemeShardId, journal] : SchemeShardIdToJournal) {
        if (journal.Resync && journal.Resync->Request && journal.Resync->Request->Recipient == pipeServer) {
            CancelResync(schemeShardId);
        }
    }
    EraseNodesIf(DelayedDdls, [&](const auto& item) {
        return item.second.Request->Recipient == pipeServer;
    });
    TVector<ui64> abandonedTxIds;
    for (const auto& [txId, ddl] : TxIdToWaitingDdl) {
        if (ddl.Request->Recipient == pipeServer) {
            abandonedTxIds.push_back(txId);
        }
    }
    for (const ui64 txId : abandonedTxIds) {
        if (TxIdToWaitingDdl.contains(txId)) {
            CancelWaitingDdl(txId);
        }
    }

    const auto forwarders = PipeServerToForwarders.find(pipeServer);
    if (forwarders == PipeServerToForwarders.end()) {
        return;
    }
    for (const auto& forwarder : forwarders->second) {
        Send(forwarder, new TEvents::TEvPoison());
    }
}

IActor* CreateDdlGateway(const TActorId& tablet, TTabletStorageInfo* info) {
    return new TDdlGateway(tablet, info);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
