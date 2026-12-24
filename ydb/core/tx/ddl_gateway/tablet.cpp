#include "ddl_forwarder.h"
#include "tablet.h"
#include "tablet_impl.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/engine/minikql/flat_local_tx_factory.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_intent.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_recorder.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <util/string/builder.h>

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_PROXY

namespace NKikimr::NDdlGateway {

using namespace NActors;
using TNavigate = NSchemeCache::TSchemeCacheNavigate;

namespace {

constexpr TDuration ResolveDatabaseInterval = TDuration::Seconds(1);
constexpr TStringBuf TopicName = "/scheme_events_gateway";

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
        hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
        sFunc(TEvDdlJournal::TEvResolveDatabase, ResolveJournalDatabase);
        HFunc(TEvDdlJournal::TEvSaveIntent, Handle);
        HFunc(TEvDdlJournal::TEvDdlFinished, Handle);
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
    JournalDatabase = AppData(ctx)->DdlGatewayConfig.GetJournalDatabase();

    for (auto& [txId, intent] : interruptedIntents) {
        DdlQueue.Enqueue(txId, GetExclusivePaths(intent));
        TxIdToRecorder.emplace(txId, Register(CreateInterruptedDdlRecorder(SelfId(), txId, std::move(intent))));
    }

    if (JournalDatabase) {
        ResolveJournalDatabase();
    }
    StartStaleTxEventsCleanup(ctx);
    SignalTabletActive(ctx);
}

void TDdlGateway::StopWork() {
    for (const auto& [forwarder, _] : ForwarderToPipeServer) {
        Send(forwarder, new TEvents::TEvPoison());
    }
    ForwarderToPipeServer.clear();
    PipeServerToForwarders.clear();

    for (const auto& [_, recorder] : TxIdToRecorder) {
        Send(recorder, new TEvents::TEvPoison());
    }
    TxIdToRecorder.clear();

    if (SchemeEventsSender) {
        Send(SchemeEventsSender, new TEvents::TEvPoison());
        SchemeEventsSender = {};
    }
}

bool TDdlGateway::IsJournalDatabaseResolved() const {
    return !JournalDatabase || JournalDatabaseChecked;
}

void TDdlGateway::ResolveJournalDatabase() {
    auto navigate = MakeHolder<TNavigate>();
    auto& entry = navigate->ResultSet.emplace_back();
    entry.Path = SplitPath(JournalDatabase);
    entry.Operation = TNavigate::OpPath;
    entry.RedirectRequired = false;
    Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()));
}

void TDdlGateway::Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
    const auto& entry = ev->Get()->Request->ResultSet.at(0);
    const bool isFound = entry.Status == TNavigate::EStatus::Ok && entry.DomainInfo;
    const bool isMissing = entry.Status == TNavigate::EStatus::PathErrorUnknown
        || entry.Status == TNavigate::EStatus::RootUnknown;
    if (!isFound) {
        YDB_LOG_WARN("DdlGateway cannot resolve the journal database",
            {"tabletId", TabletID()},
            {"database", JournalDatabase},
            {"status", TStringBuilder() << entry.Status});
        Schedule(ResolveDatabaseInterval, new TEvDdlJournal::TEvResolveDatabase());
    }
    if (!isFound && !isMissing) {
        return;
    }

    if (isFound) {
        auto& source = JournalSource.emplace();
        source.SchemeShardId = entry.DomainInfo->ExtractSchemeShard();
        source.Database.SetPath(CanonizePath(JournalDatabase));
        entry.DomainInfo->DomainKey.ToProto(source.Database.MutablePathId());
        if (const auto factory = AppData()->SchemeEventsSenderFactory) {
            SchemeEventsSender = Register(factory(
                TabletID(), source.SchemeShardId, source.Database.GetPath(), source.Database.GetPath() + TopicName));
        }
    }
    JournalDatabaseChecked = true;
    ExecuteDelayedDdls();
}

void TDdlGateway::ExecuteDelayedDdls() {
    for (auto& ev : std::exchange(DelayedDdls, {})) {
        Handle(ev);
    }
}

void TDdlGateway::Handle(TEvDdlGateway::TEvForwardDdl::TPtr& ev) {
    if (!IsJournalDatabaseResolved()) {
        DelayedDdls.push_back(std::move(ev));
        return;
    }

    const auto& request = ev->Get()->Record;
    const bool isRecorded = JournalSource
        && request.GetSchemeShardId() == JournalSource->SchemeShardId
        && !DdlQueue.Contains(GetDdlTxId(request));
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
    auto intent = MakeDdlIntent(request, JournalSource->Database);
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
    }
}

void TDdlGateway::StartRecorder(ui64 txId) {
    const auto waiting = TxIdToWaitingDdl.find(txId);
    auto ddl = std::move(waiting->second);
    TxIdToWaitingDdl.erase(waiting);
    TxIdToRecorder.emplace(txId, Register(CreateDdlRecorder(
        SelfId(), txId, std::move(ddl.Intent), std::move(ddl.Request))));
}

void TDdlGateway::ReleaseDdl(ui64 txId) {
    TxIdToRecorder.erase(txId);
    for (const ui64 nextTxId : DdlQueue.Release(txId)) {
        StartRecorder(nextTxId);
    }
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
    const auto forwarders = PipeServerToForwarders.find(ev->Get()->ServerId);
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
