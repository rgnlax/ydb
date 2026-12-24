#include "ddl_forwarder.h"
#include "tablet.h"
#include "tablet_impl.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/engine/minikql/flat_local_tx_factory.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_intent.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_recorder.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_PROXY

namespace NKikimr::NDdlGateway {

using namespace NActors;
using TNavigate = NSchemeCache::TSchemeCacheNavigate;

namespace {

constexpr TDuration ResolveDatabasesInterval = TDuration::Seconds(1);
constexpr TDuration WaitingDdlTimeout = TDuration::Seconds(30);
constexpr TStringBuf TopicName = "/scheme_events_gateway";

bool IsRunningDatabase(const TNavigate::TEntry& entry) {
    if (entry.Status != TNavigate::EStatus::Ok || !entry.DomainInfo) {
        return false;
    }
    switch (entry.Kind) {
        case TNavigate::KindExtSubdomain:
            return entry.DomainInfo->Params.HasSchemeShard();
        case TNavigate::KindSubdomain:
            return true;
        default:
            return entry.Path.size() == 1;
    }
}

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
        sFunc(TEvDdlJournal::TEvResolveDatabases, ResolveDatabases);
        HFunc(TEvDdlJournal::TEvSaveIntent, Handle);
        hFunc(TEvDdlJournal::TEvDdlAccepted, Handle);
        HFunc(TEvDdlJournal::TEvDdlFinished, Handle);
        hFunc(TEvDdlJournal::TEvWaitingDdlExpired, Handle);
        sFunc(TEvDdlJournal::TEvDelayedDdlsExpired, RejectDelayedDdls);
        HFunc(TEvReadTxEvents, Handle);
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
            .ActorId = Register(CreateInterruptedDdlRecorder(SelfId(), txId, std::move(intent))),
        });
    }

    ResolveDatabases();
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
        StopSchemeEventsSender(schemeShardId);
    }
}

bool TDdlGateway::IsJournalOpen(ui64 schemeShardId) const {
    const auto journal = SchemeShardIdToJournal.find(schemeShardId);
    return journal != SchemeShardIdToJournal.end()
        && journal->second.IsRecording
        && !DatabaseToSearch.contains(journal->second.Database.GetPath());
}

bool TDdlGateway::AreDatabasesChecked() const {
    return AllOf(DatabaseToSearch, [](const auto& item) {
        return item.second.IsChecked;
    });
}

void TDdlGateway::ResolveDatabases() {
    DatabasesResolveScheduled = false;
    if (DatabaseToSearch.empty()) {
        return;
    }
    auto navigate = MakeHolder<TNavigate>();
    for (const auto& [database, _] : DatabaseToSearch) {
        auto& entry = navigate->ResultSet.emplace_back();
        entry.Path = SplitPath(database);
        entry.Operation = TNavigate::OpPath;
        entry.RedirectRequired = false;
    }
    Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()));
}

void TDdlGateway::ScheduleDatabasesResolve() {
    if (!std::exchange(DatabasesResolveScheduled, true)) {
        Schedule(ResolveDatabasesInterval, new TEvDdlJournal::TEvResolveDatabases());
    }
}

void TDdlGateway::Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev, const TActorContext& ctx) {
    for (const auto& entry : ev->Get()->Request->ResultSet) {
        const TString database = CanonizePath(entry.Path);
        const auto search = DatabaseToSearch.find(database);
        if (search == DatabaseToSearch.end()) {
            continue;
        }
        if (IsRunningDatabase(entry)) {
            OpenJournal(database, entry, ctx);
            continue;
        }

        const bool isMissing = entry.Status == TNavigate::EStatus::Ok
            || entry.Status == TNavigate::EStatus::PathErrorUnknown
            || entry.Status == TNavigate::EStatus::RootUnknown;
        search->second.IsChecked = search->second.IsChecked || isMissing;
        if (!std::exchange(search->second.IsFailureLogged, true)) {
            YDB_LOG_WARN("DdlGateway cannot resolve a journal database",
                {"tabletId", TabletID()},
                {"database", database},
                {"status", TStringBuilder() << entry.Status});
        }
        ScheduleDatabasesResolve();
    }
    ExecuteDelayedDdls();
}

void TDdlGateway::OpenJournal(const TString& database, const TNavigate::TEntry& entry, const TActorContext& ctx) {
    const ui64 schemeShardId = entry.DomainInfo->ExtractSchemeShard();
    auto& journal = SchemeShardIdToJournal[schemeShardId];
    if (journal.IsRecording) {
        if (journal.Database.GetPath() != database) {
            YDB_LOG_WARN("DdlGateway already records DDLs of this SchemeShard for another database",
                {"tabletId", TabletID()},
                {"schemeShardId", schemeShardId},
                {"database", database},
                {"recordedDatabase", journal.Database.GetPath()});
            DatabaseToSearch.erase(database);
        }
        return;
    }

    journal.IsRecording = true;
    journal.Database.SetPath(database);
    entry.DomainInfo->DomainKey.ToProto(journal.Database.MutablePathId());
    ExecuteOpenJournal(schemeShardId, ctx);
}

void TDdlGateway::StartSchemeEventsSender(ui64 schemeShardId) {
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    const auto& database = journal.Database.GetPath();
    if (const auto factory = AppData()->SchemeEventsSenderFactory) {
        journal.SchemeEventsSender = Register(factory(TabletID(), schemeShardId, database, database + TopicName));
    }
    Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchPathId(
        TPathId::FromProto(journal.Database.GetPathId()), schemeShardId));
    DatabaseToSearch.erase(database);
    ExecuteDelayedDdls();
}

void TDdlGateway::StopSchemeEventsSender(ui64 schemeShardId) {
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    if (!std::exchange(journal.IsRecording, false)) {
        return;
    }
    Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove(schemeShardId));
    if (const auto sender = std::exchange(journal.SchemeEventsSender, {})) {
        Send(sender, new TEvents::TEvPoison());
    }
}

void TDdlGateway::Handle(TEvTxProxySchemeCache::TEvWatchNotifyDeleted::TPtr& ev, const TActorContext& ctx) {
    const auto journal = SchemeShardIdToJournal.find(ev->Get()->Key);
    if (journal != SchemeShardIdToJournal.end() && journal->second.IsRecording) {
        CloseJournal(ev->Get()->Key, ctx);
    }
}

void TDdlGateway::CloseJournal(ui64 schemeShardId, const TActorContext& ctx) {
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    YDB_LOG_NOTICE("DdlGateway closes the journal of a deleted database",
        {"tabletId", TabletID()},
        {"schemeShardId", schemeShardId},
        {"database", journal.Database.GetPath()});
    StopSchemeEventsSender(schemeShardId);
    journal.WaitingRead = {};

    TVector<ui64> waitingTxIds;
    for (const auto& [txId, ddl] : TxIdToWaitingDdl) {
        if (ddl.Intent.GetSchemeShardId() == schemeShardId) {
            waitingTxIds.push_back(txId);
        }
    }
    for (const ui64 txId : waitingTxIds) {
        RejectDdl(TxIdToWaitingDdl.at(txId).Request);
        TxIdToWaitingDdl.erase(txId);
        DdlQueue.Cancel(txId);
    }

    TVector<ui64> recordedTxIds;
    for (const auto& [txId, recorder] : TxIdToRecorder) {
        if (recorder.SchemeShardId == schemeShardId) {
            Send(recorder.ActorId, new TEvents::TEvPoison());
            recordedTxIds.push_back(txId);
        }
    }
    for (const ui64 txId : recordedTxIds) {
        TxIdToRecorder.erase(txId);
        if (DdlQueue.Contains(txId)) {
            DdlQueue.Release(txId);
        }
    }

    ExecuteCloseJournal(schemeShardId, std::move(recordedTxIds), ctx);
    DatabaseToSearch[journal.Database.GetPath()].IsChecked = true;
    ScheduleDatabasesResolve();
}

void TDdlGateway::ExecuteDelayedDdls() {
    for (auto& ev : std::exchange(DelayedDdls, {})) {
        Handle(ev);
    }
}

void TDdlGateway::Handle(TEvDdlGateway::TEvForwardDdl::TPtr& ev) {
    const auto& request = ev->Get()->Record;
    const bool isJournalOpen = IsJournalOpen(request.GetSchemeShardId());
    if (!isJournalOpen && !AreDatabasesChecked()) {
        if (DelayedDdls.empty()) {
            Schedule(WaitingDdlTimeout, new TEvDdlJournal::TEvDelayedDdlsExpired());
        }
        DelayedDdls.push_back(std::move(ev));
        return;
    }

    const ui64 txId = GetDdlTxId(request);
    const bool isRecorded = isJournalOpen
        && !TxIdToWaitingDdl.contains(txId)
        && !TxIdToRecorder.contains(txId);
    if (isRecorded) {
        RecordDdl(std::move(ev));
    } else {
        ForwardDdl(std::move(ev));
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
    auto intent = MakeDdlIntent(request, SchemeShardIdToJournal.at(request.GetSchemeShardId()).Database);
    if (intent.ChangesSize() == 0) {
        YDB_LOG_WARN("DdlGateway does not record a DDL of this kind yet",
            {"tabletId", TabletID()},
            {"txId", GetDdlTxId(request)},
            {"kind", static_cast<int>(request.GetDdlCase())});
        return ForwardDdl(std::move(ev));
    }

    const ui64 txId = GetDdlTxId(request);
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

void TDdlGateway::RejectDelayedDdls() {
    if (AreDatabasesChecked()) {
        return;
    }
    for (const auto& ev : std::exchange(DelayedDdls, {})) {
        RejectDdl(ev);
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
    EraseIf(DelayedDdls, [&](const auto& ddl) {
        return ddl->Recipient == pipeServer;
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
