#include "logging.h"
#include "private_events.h"
#include "schema.h"
#include "scheme_object_event_dispatcher.h"
#include "scheme_object_event_handlers.h"
#include "target_scheme_object_events.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/naming_conventions/scheme_object_names.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using namespace NSchemeShard;

namespace {

using TProducersTable = TControllerSchema::SchemeObjectEventProducers;

class TSchemeObjectEventApplier: public TActorBootstrapped<TSchemeObjectEventApplier> {
    void AllocateTxId() {
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        Become(&TThis::StateAllocateTxId);
    }

    STATEFN(StateAllocateTxId) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateAllocateTxId"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        TxId = ev->Get()->TxId;
        PipeCache = ev->Get()->Services.LeaderPipeCache;
        DescribeDst();
    }

    void DescribeDst() {
        Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvDescribeScheme(DstPath), SchemeShardId, true));
        Become(&TThis::StateDescribeDst);
    }

    STATEFN(StateDescribeDst) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateDescribeDst"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto& record = ev->Get()->GetRecord();
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusSuccess:
        case NKikimrScheme::StatusPathDoesNotExist:
            return Propose(record.GetPathDescription());
        default:
            return Fail(record.GetStatus(), record.GetReason());
        }
    }

    void Propose(const NKikimrSchemeOp::TPathDescription& dst) {
        auto ev = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(TxId, SchemeShardId);
        auto& tx = *ev->Record.AddTransaction();
        tx = Handler.BuildOperation(Event, DstPath, dst);
        tx.SetInternal(true);
        OperationType = tx.GetOperationType();

        Send(PipeCache, new TEvPipeCache::TEvForward(ev.Release(), SchemeShardId, true));
        Become(&TThis::StateExecute);
    }

    STATEFN(StateExecute) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateExecute"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
            hFunc(TEvSchemeShard::TEvNotifyTxCompletionResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        if (record.GetTxId() != TxId) {
            return;
        }

        if (record.GetStatus() == NKikimrScheme::StatusAccepted) {
            Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvNotifyTxCompletion(TxId), SchemeShardId));
            return;
        }

        Finish(record.GetStatus(), record.GetReason());
    }

    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev) {
        if (ev->Get()->Record.GetTxId() == TxId) {
            Reply(NKikimrScheme::StatusSuccess);
        }
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        if (ev->Get()->TabletId == SchemeShardId) {
            Retry();
        }
    }

    static bool IsRetryable(NKikimrScheme::EStatus status) {
        switch (status) {
        case NKikimrScheme::StatusNotAvailable:
        case NKikimrScheme::StatusMultipleModifications:
        case NKikimrScheme::StatusResourceExhausted:
            return true;
        default:
            return false;
        }
    }

    static bool IsAlreadyApplied(NKikimrSchemeOp::EOperationType type, NKikimrScheme::EStatus status) {
        if (type == NKikimrSchemeOp::ESchemeOpMkDir) {
            return status == NKikimrScheme::StatusAlreadyExists;
        }
        return type == NKikimrSchemeOp::ESchemeOpRmDir && status == NKikimrScheme::StatusPathDoesNotExist;
    }

    void Finish(NKikimrScheme::EStatus status, const TString& reason) {
        if (status == NKikimrScheme::StatusSuccess || IsAlreadyApplied(OperationType, status)) {
            return Reply(NKikimrScheme::StatusSuccess);
        }

        Fail(status, reason);
    }

    void Fail(NKikimrScheme::EStatus status, const TString& reason) {
        if (status == NKikimrScheme::StatusPathDoesNotExist
            && (OperationType == NKikimrSchemeOp::ESchemeOpModifyACL || OperationType == NKikimrSchemeOp::ESchemeOpAlterUserAttributes)
            && MissingPathRetries < MaxMissingPathRetries)
        {
            ++MissingPathRetries;
            return Retry();
        }

        if (IsRetryable(status)) {
            return Retry();
        }

        YDB_LOG_ERROR("Error",
            {"path", DstPath},
            {"status", status},
            {"reason", reason});
        Reply(status, reason);
    }

    void Retry() {
        YDB_LOG_DEBUG("Retry");
        Schedule(RetryInterval, new TEvents::TEvWakeup);
        Become(&TThis::StateRetry);
    }

    STATEFN(StateRetry) {
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvWakeup, AllocateTxId);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void Reply(NKikimrScheme::EStatus status, const TString& error = {}) {
        Send(Parent, new TEvPrivate::TEvSchemeObjectEventApplied(ReplicationId, TargetId, status, error));
        PassAway();
    }

    void PassAway() override {
        if (PipeCache) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(SchemeShardId));
        }
        TActorBootstrapped<TSchemeObjectEventApplier>::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_ALTERER;
    }

    explicit TSchemeObjectEventApplier(const TActorId& parent, ui64 schemeShardId, ui64 rid, ui64 tid,
            const NKikimrSchemeObjectEvents::TEvent& event, const TString& dstPath, const ISchemeObjectEventHandler& handler)
        : Parent(parent)
        , SchemeShardId(schemeShardId)
        , ReplicationId(rid)
        , TargetId(tid)
        , Event(event)
        , DstPath(dstPath)
        , Handler(handler)
        , LogPrefix(CreateActorLogPrefix("SchemeObjectEventApplier", ReplicationId, TargetId))
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        AllocateTxId();
    }

    STATEFN(StateBase) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateBase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const ui64 SchemeShardId;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const NKikimrSchemeObjectEvents::TEvent Event;
    const TString DstPath;
    const ISchemeObjectEventHandler& Handler;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    ui64 TxId = 0;
    TActorId PipeCache;
    NKikimrSchemeOp::EOperationType OperationType = NKikimrSchemeOp::ESchemeOpModifyACL;
    ui32 MissingPathRetries = 0;
    static constexpr ui32 MaxMissingPathRetries = 15;
    static constexpr auto RetryInterval = TDuration::Seconds(1);

}; // TSchemeObjectEventApplier

TString ToSourcePath(const TString& path, const TString& database) {
    return CanonizePath(IsStartWithSlash(path) ? path : database + "/" + path);
}

bool HasInternalName(const TString& path) {
    return AnyOf(SplitPath(path), [](const auto& name) {
        return NNaming::IsInternalName(name);
    });
}

std::optional<TString> MapToDst(const TReplication& replication, const NKikimrSchemeObjectEvents::TEvent& event) {
    const auto database = GetEventsSourceDatabase(replication.GetConfig(), replication.GetDatabase());
    const auto path = ToSourcePath(event.GetEntity().GetPath().GetPath(), database);
    if (HasInternalName(path)) {
        return std::nullopt;
    }

    for (const auto* target : replication.GetTargets()) {
        if (target->GetKind() != TReplication::ETargetKind::SchemeObjectEvents
            && ToSourcePath(target->GetSrcPath(), database) == path)
        {
            if (target->GetKind() == TReplication::ETargetKind::Table
                && (event.HasTableCreated() || event.HasTableDropped()))
            {
                return std::nullopt;
            }
            if (target->GetKind() == TReplication::ETargetKind::Topic
                && (event.HasTopicCreated() || event.HasTopicAltered() || event.HasTopicDropped()))
            {
                return std::nullopt;
            }
            return target->GetDstPath();
        }
    }

    std::optional<std::pair<TString, TString>> best;
    for (const auto& root : replication.GetConfig().GetSpecific().GetTargets()) {
        const auto src = ToSourcePath(root.GetSrcPath(), database);
        const bool covers = path == src || src == "/" || path.StartsWith(src + "/");
        if (covers && (!best || src.size() > best->first.size())) {
            best.emplace(src, root.GetDstPath());
        }
    }

    if (!best) {
        return std::nullopt;
    }

    return CanonizePath(TStringBuilder() << best->second << '/' << path.substr(best->first.size()));
}

} // anonymous namespace

bool TSchemeObjectEventDispatcher::Load(NIceDb::TNiceDb& db) {
    auto rowset = db.Table<TProducersTable>().Select();
    if (!rowset.IsReady()) {
        return false;
    }

    while (!rowset.EndOfSet()) {
        const auto key = std::make_tuple(
            rowset.GetValue<TProducersTable::ReplicationId>(),
            rowset.GetValue<TProducersTable::TargetId>(),
            rowset.GetValue<TProducersTable::ProducerId>());
        LastSeqNo[key] = rowset.GetValue<TProducersTable::LastSeqNo>();
        if (!rowset.Next()) {
            return false;
        }
    }

    return true;
}

void TSchemeObjectEventDispatcher::Clear() {
    LastSeqNo.clear();
    InFlight.clear();
}

void TSchemeObjectEventDispatcher::Shutdown(const TActorContext& ctx) {
    for (const auto& [_, inFlight] : InFlight) {
        if (inFlight.Applier) {
            ctx.Send(inFlight.Applier, new TEvents::TEvPoison());
        }
    }
    InFlight.clear();
}

TSchemeObjectEventDispatcher::TDecision TSchemeObjectEventDispatcher::Decide(
        const TReplication& replication, ui64 targetId, const NKikimrSchemeObjectEvents::TEvent& event) const
{
    const auto rid = replication.GetId();
    const auto* last = LastSeqNo.FindPtr(std::make_tuple(rid, targetId, event.GetProducerId()));
    if (last && event.GetSeqNo() <= *last) {
        return {.Action = EAction::Acknowledge};
    }

    if (InFlight.contains(std::make_pair(rid, targetId))) {
        return {.Action = EAction::Wait};
    }

    const auto* handler = FindSchemeObjectEventHandler(event.GetChangeCase());
    if (!handler) {
        return {.Action = EAction::Fail, .Error = TStringBuilder()
            << "Unsupported scheme object event " << static_cast<ui32>(event.GetChangeCase())
            << " from producer " << event.GetProducerId() << " with seqNo " << event.GetSeqNo()
            << ": upgrade the destination database"};
    }

    if (!event.GetEntity().HasPath() || event.GetEntity().GetPath().GetPath().empty()) {
        return {.Action = EAction::Fail, .Error = TStringBuilder()
            << "Scheme object event from producer " << event.GetProducerId() << " with seqNo " << event.GetSeqNo()
            << " has no path"};
    }

    auto dstPath = MapToDst(replication, event);
    if (!dstPath) {
        return {.Action = EAction::Skip};
    }

    if (handler->RequiresDatabaseRoot()) {
        const auto srcDatabase = CanonizePath(GetEventsSourceDatabase(replication.GetConfig(), replication.GetDatabase()));
        if (CanonizePath(event.GetEntity().GetPath().GetPath()) != srcDatabase
            || CanonizePath(*dstPath) != CanonizePath(replication.GetDatabase()))
        {
            return {.Action = EAction::Skip};
        }
    }

    return {.Action = EAction::Apply, .DstPath = std::move(*dstPath), .Handler = handler};
}

void TSchemeObjectEventDispatcher::Begin(const TWorkerId& worker, ui64 offset,
        const NKikimrSchemeObjectEvents::TEvent& event, const TString& dstPath)
{
    InFlight.emplace(std::make_pair(worker.ReplicationId(), worker.TargetId()), TInFlight{
        .Worker = worker,
        .Offset = offset,
        .ProducerId = event.GetProducerId(),
        .SeqNo = event.GetSeqNo(),
        .DstPath = dstPath,
    });
}

void TSchemeObjectEventDispatcher::Start(const TReplication& replication, ui64 targetId,
        const NKikimrSchemeObjectEvents::TEvent& event, const ISchemeObjectEventHandler& handler, const TActorContext& ctx)
{
    auto it = InFlight.find(std::make_pair(replication.GetId(), targetId));
    if (it == InFlight.end() || it->second.Applier) {
        return;
    }

    it->second.Applier = ctx.Register(new TSchemeObjectEventApplier(ctx.SelfID, replication.GetSchemeShardId(),
        replication.GetId(), targetId, event, it->second.DstPath, handler));
}

std::optional<TSchemeObjectEventDispatcher::TInFlight> TSchemeObjectEventDispatcher::Finish(
        ui64 replicationId, ui64 targetId, const TActorId& applier)
{
    auto it = InFlight.find(std::make_pair(replicationId, targetId));
    if (it == InFlight.end() || it->second.Applier != applier) {
        return std::nullopt;
    }

    auto result = std::move(it->second);
    InFlight.erase(it);
    return result;
}

void TSchemeObjectEventDispatcher::PersistApplied(NIceDb::TNiceDb& db, ui64 replicationId, ui64 targetId,
        ui64 producerId, ui64 seqNo)
{
    LastSeqNo[std::make_tuple(replicationId, targetId, producerId)] = seqNo;
    db.Table<TProducersTable>().Key(replicationId, targetId, producerId).Update(
        NIceDb::TUpdate<TProducersTable::LastSeqNo>(seqNo));
}

void TSchemeObjectEventDispatcher::RemoveTarget(NIceDb::TNiceDb& db, ui64 replicationId, ui64 targetId) {
    auto it = LastSeqNo.lower_bound(std::make_tuple(replicationId, targetId, ui64(0)));
    while (it != LastSeqNo.end() && std::get<0>(it->first) == replicationId && std::get<1>(it->first) == targetId) {
        db.Table<TProducersTable>().Key(replicationId, targetId, std::get<2>(it->first)).Delete();
        it = LastSeqNo.erase(it);
    }

    Cancel(replicationId, targetId);
}

void TSchemeObjectEventDispatcher::Cancel(ui64 replicationId, ui64 targetId) {
    if (auto inFlight = InFlight.find(std::make_pair(replicationId, targetId)); inFlight != InFlight.end()) {
        if (inFlight->second.Applier) {
            TlsActivationContext->AsActorContext().Send(inFlight->second.Applier, new TEvents::TEvPoison());
        }
        InFlight.erase(inFlight);
    }
}

}
