#include "event_util.h"
#include "logging.h"
#include "private_events.h"
#include "stream_creator.h"
#include "stream_remover.h"
#include "target_with_stream.h"
#include "util.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/scheme_object_events/events.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/protos/metrics_config.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <library/cpp/json/json_reader.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

const TString ReplicationConsumerName = "replicationConsumer";

using TMetricsConfig = NKikimrProto::NMetricsConfig::TMetricsConfig;

namespace {

class TWorkerRegistar: public TActorBootstrapped<TWorkerRegistar> {
    static constexpr ui64 IndexImplCookie = 1;

    void ReportMismatch() {
        auto result = MakeHolder<TEvPrivate::TEvCompleteWorkerSet>(ReplicationId, TargetId);
        result->StreamMismatch = true;
        Send(Parent, result.Release());
        Retry();
    }

    void RecheckStream() {
        YDB_LOG_WARN("Source changefeed absent or replaced, rechecking table generation",
            {"streamPath", SrcStreamPath},
            {"expected", StreamCreatedAt});
        if (!IndexPath) {
            Send(Parent, new TEvPrivate::TEvRunSchemaSyncRound(ReplicationId, true, TargetId));
        }
        if (!SeenMismatch) {
            SeenMismatch = true;
            return Retry();
        }
        if (IndexPath) {
            Send(YdbProxy, new TEvYdbProxy::TEvDescribeTableRequest(TString(ExtractParent(IndexPath)), {}));
            return;
        }
        ReportMismatch();
    }

    void Handle(TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            if (ev->Cookie == IndexImplCookie
                && EqualToOneOf(result.GetStatus(), NYdb::EStatus::SCHEME_ERROR, NYdb::EStatus::NOT_FOUND))
            {
                return Retry();
            }
            return IsRetryableError(result) ? Retry() : ReportMismatch();
        }
        const auto& table = result.GetTableDescription();
        if (ev->Cookie == IndexImplCookie) {
            const auto& created = NYdb::TProtoAccessor::GetProto(table).self().created_at();
            if ((!created.plan_step() && created.tx_id())
                || (StreamCreatedAt.Step && created.plan_step() > StreamCreatedAt.Step))
            {
                return Retry();
            }
            return ReportMismatch();
        }
        const auto indexName = ExtractBase(IndexPath);
        if (!AnyOf(table.GetIndexDescriptions(), [&](const auto& index) {
            return TStringBuf(index.GetIndexName()) == indexName;
        })) {
            return Retry();
        }
        const TString stream(ExtractBase(SrcStreamPath));
        for (const auto& feed : table.GetChangefeedDescriptions()) {
            if (TStringBuf(feed.GetName()) != BaseStream) {
                continue;
            }
            for (const auto& [key, value] : feed.GetAttributes()) {
                NJson::TJsonValue receipt;
                if (TStringBuf(key).StartsWith(NSchemeObjectEvents::RetiredIndexAttribute)
                    && NJson::ReadJsonTree(TStringBuf(value), &receipt) && receipt.IsMap()
                    && receipt["name"].GetString() == indexName && receipt["streams"].IsMap()
                    && receipt["streams"][stream].GetUInteger() == StreamCreatedAt.TxId)
                {
                    return Retry();
                }
            }
        }
        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTableRequest(TString(ExtractParent(SrcStreamPath)), {}),
            0, IndexImplCookie);
    }

    void Handle(TEvYdbProxy::TEvDescribeTopicResponse::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            if (VerifyStream && EqualToOneOf(result.GetStatus(), NYdb::EStatus::SCHEME_ERROR, NYdb::EStatus::NOT_FOUND)) {
                return RecheckStream();
            }
            if (IsRetryableError(result)) {
                YDB_LOG_WARN("Error of resolving topic",
                    {"streamPath", SrcStreamPath},
                    {"ev", ev->Get()->ToString()},
                    {"outcome", "retry"});
                return Retry();
            }

            if (VerifyStream) {
                return RecheckStream();
            }
            YDB_LOG_ERROR("Error of resolving topic",
                {"streamPath", SrcStreamPath},
                {"ev", ev->Get()->ToString()},
                {"outcome", "stop"});
            return; // TODO: hard error
        }

        // After MOVE a new table and a different changefeed may already use both
        // old names. Check the persisted generation before registering any worker.
        const auto& created = result.GetTopicDescription().GetCreationTimestamp();
        if (VerifyStream) {
            if (!StreamCreatedAt.TxId || (created.TxId && created.TxId != StreamCreatedAt.TxId)
                || (created.PlanStep && StreamCreatedAt.Step && created.PlanStep != StreamCreatedAt.Step))
            {
                return RecheckStream();
            }
            if (!created.TxId) {
                PendingTopic = std::move(ev);
                Send(YdbProxy, new TEvYdbProxy::TEvDescribePathRequest(SrcStreamPath, {}));
                return;
            }
        }
        RegisterWorkers(result);
    }

    void Handle(TEvYdbProxy::TEvDescribePathResponse::TPtr& ev) {
        const auto topic = std::move(PendingTopic);
        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            return IsRetryableError(result) ? Retry() : RecheckStream();
        }
        using EType = NYdb::NScheme::ESchemeEntryType;
        const auto& entry = result.GetEntry();
        if (!EqualToOneOf(entry.Type, EType::Topic, EType::PqGroup)
            || entry.CreatedAt.TxId != StreamCreatedAt.TxId
            || (entry.CreatedAt.PlanStep && StreamCreatedAt.Step && entry.CreatedAt.PlanStep != StreamCreatedAt.Step))
        {
            return RecheckStream();
        }
        RegisterWorkers(topic->Get()->Result);
    }

    void RegisterWorkers(const NYdb::NTopic::TDescribeTopicResult& result) {
        for (const auto& partition : result.GetTopicDescription().GetPartitions()) {
            if (!partition.GetParentPartitionIds().empty()) {
                continue;
            }

            auto ev = MakeRunWorkerEv(
                ReplicationId, TargetId, Config, partition.GetPartitionId(),
                ConnectionParams, ConsistencySettings, SrcStreamPath, SrcStreamConsumerName, DstPathId,
                BatchingSettings, Database, MetricsLevel, Location);
            Send(Parent, std::move(ev));
        }

        Send(Parent, new TEvPrivate::TEvCompleteWorkerSet(ReplicationId, TargetId));

        const auto& created = result.GetTopicDescription().GetCreationTimestamp();
        if (ReplicationPathId && StreamCreatedAt.TxId && (!created.TxId || StreamCreatedAt.TxId == created.TxId)
            && (!created.PlanStep || StreamCreatedAt.Step == created.PlanStep))
        {
            return DescribeReplica();
        }
        PassAway();
    }

    void DescribeReplica() {
        Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvForward(
            new NSchemeShard::TEvSchemeShard::TEvDescribeScheme(ReplicaTableId), ReplicaTableId.OwnerId));
        Become(&TThis::StateConfirmReplica);
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto& record = ev->Get()->GetRecord();
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusSuccess:
            break;
        case NKikimrScheme::StatusPathDoesNotExist:
        case NKikimrScheme::StatusSchemeError:
        case NKikimrScheme::StatusAccessDenied:
        case NKikimrScheme::StatusInvalidParameter:
        case NKikimrScheme::StatusPreconditionFailed:
            return PassAway();
        default:
            return Retry();
        }

        const auto& config = record.GetPathDescription().GetTable().GetReplicationConfig();
        using TConfig = NKikimrSchemeOp::TTableReplicationConfig;
        const auto level = ConsistencySettings.HasGlobal() ? TConfig::CONSISTENCY_LEVEL_GLOBAL : TConfig::CONSISTENCY_LEVEL_ROW;
        if (!ReplicationPathId || !config.HasOwnerPathId() || TPathId::FromProto(config.GetOwnerPathId()) != ReplicationPathId
            || config.GetMode() != TConfig::REPLICATION_MODE_READ_ONLY || config.GetConsistencyLevel() != level)
        {
            return PassAway();
        }

        NYdb::NTopic::TAlterTopicSettings settings;
        settings.BeginAlterConsumer(SrcStreamConsumerName).BeginAlterAttributes()
            .Add("_ydb_replica_schema_ready_for", ToString(StreamCreatedAt.TxId));
        Send(YdbProxy, new TEvYdbProxy::TEvAlterTopicRequest(SrcStreamPath, settings));
    }

    void Handle(TEvYdbProxy::TEvAlterTopicResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess() && IsRetryableError(result)) {
            return Retry();
        }
        PassAway();
    }

    STATEFN(StateConfirmReplica) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateConfirmReplica"});
        switch (ev->GetTypeRewrite()) {
            hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            hFunc(TEvYdbProxy::TEvAlterTopicResponse, Handle);
            sFunc(TEvPipeCache::TEvDeliveryProblem, Retry);
            sFunc(TEvents::TEvWakeup, DescribeReplica);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void Retry() {
        YDB_LOG_DEBUG("Retry");
        Schedule(TDuration::Seconds(10), new TEvents::TEvWakeup());
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_TABLE_WORKER_REGISTAR;
    }

    explicit TWorkerRegistar(
            const TActorId& parent,
            const TActorId& proxy,
            const NKikimrReplication::TConnectionParams& connectionParams,
            const NKikimrReplication::TConsistencySettings& consistencySettings,
            ui64 rid,
            const TReplication::ITarget& target,
            const TReplication::ITarget* base,
            const TPathId& replicationPathId,
            const NKikimrReplication::TBatchingSettings& batchingSettings,
            const TString& database,
            const TMetricsConfig& metricsConfig,
            const NKikimrReplication::TReplicationLocationConfig& location)
        : Parent(parent)
        , YdbProxy(proxy)
        , ConnectionParams(connectionParams)
        , ConsistencySettings(consistencySettings)
        , ReplicationId(rid)
        , TargetId(target.GetId())
        , SrcStreamPath(target.GetStreamPath())
        , SrcStreamConsumerName(target.GetStreamConsumerName())
        , DstPathId(target.GetDstPathId())
        , ReplicationPathId(replicationPathId)
        , ReplicaTableId(base ? base->GetDstPathId() : target.GetDstPathId())
        , StreamCreatedAt(target.GetStreamCreatedAt().value_or(TRowVersion::Min()))
        , VerifyStream(target.RequiresStreamConfirmation())
        , IndexPath(base ? target.GetSrcIndexPath() : TString())
        , BaseStream(base ? base->GetStreamName() : TString())
        , LogPrefix(CreateActorLogPrefix("TableWorkerRegistar", ReplicationId, TargetId))
        , Config(target.GetConfig())
        , BatchingSettings(batchingSettings)
        , Database(database)
        , MetricsLevel(metricsConfig.GetLevel())
        , Location(location)
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        Become(&TThis::StateWork);
        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTopicRequest(SrcStreamPath, {}));
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTopicResponse, Handle);
            hFunc(TEvYdbProxy::TEvDescribePathResponse, Handle);
            hFunc(TEvYdbProxy::TEvDescribeTableResponse, Handle);
            sFunc(TEvents::TEvWakeup, Bootstrap);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const TActorId YdbProxy;
    const NKikimrReplication::TConnectionParams ConnectionParams;
    const NKikimrReplication::TConsistencySettings ConsistencySettings;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const TString SrcStreamPath;
    const TString SrcStreamConsumerName;
    const TPathId DstPathId;
    const TPathId ReplicationPathId;
    const TPathId ReplicaTableId;
    const TRowVersion StreamCreatedAt;
    const bool VerifyStream;
    const TString IndexPath;
    const TString BaseStream;
    bool SeenMismatch = false;
    TEvYdbProxy::TEvDescribeTopicResponse::TPtr PendingTopic;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;
    const TReplication::ITarget::IConfig::TPtr Config;
    const NKikimrReplication::TBatchingSettings BatchingSettings;
    const TString Database;
    TMetricsConfig::EMetricsLevel MetricsLevel;
    NKikimrReplication::TReplicationLocationConfig Location;

}; // TWorkerRegistar

} // namespace

TTargetWithStreamStats::TTargetWithStreamStats(TInstant startTime)
    : CollectionStartTime(startTime)
{
}

void TTargetWithStreamStats::RemoveWorker(ui64) {
    // nop
}

bool TTargetWithStreamStats::UpdateWithSingleStatsItem(ui64, ui64 key, i64 value) {
    switch (static_cast<NKikimrReplication::TWorkerStats::EStatsKeys>(key)) {
    case NKikimrReplication::TWorkerStats::READ_BYTES:
        ReadBytes.Add(value);
        break;
    case NKikimrReplication::TWorkerStats::READ_MESSAGES:
        ReadMessages.Add(value);
        break;
    case NKikimrReplication::TWorkerStats::WRITE_BYTES:
        WriteBytes.Add(value);
        break;
    case NKikimrReplication::TWorkerStats::WRITE_ROWS:
        WriteRows.Add(value);
        break;
    case NKikimrReplication::TWorkerStats::DECOMPRESS_ELAPSED_CPU:
        DecompressionCpuTime.Add(value);
        break;
    default:
        return false;
    }

    return true;
}

void TTargetWithStreamStats::Serialize(NKikimrReplication::TEvDescribeReplicationResult& destination, bool) const {
    auto& dstStats = *destination.MutableStats();
    ReadBytes.ToProto(*dstStats.MutableReadBytes(), 1);
    ReadMessages.ToProto(*dstStats.MutableReadMessages(), 1);
    WriteBytes.ToProto(*dstStats.MutableWriteBytes(), 1);
    WriteRows.ToProto(*dstStats.MutableWriteRows(), 1);
    DecompressionCpuTime.ToProto(*dstStats.MutableDecompressionCpuTime(), 1'000'000);
    dstStats.MutableStatsCollectionStart()->CopyFrom(NProtoInterop::CastToProto(CollectionStartTime));
}

bool TTargetWithStreamCounters::UpdateWithSingleStatsItem(ui64, ui64 key, i64 value) {
    if (!CountersGroup) {
        return false;
    }

    switch (static_cast<NKikimrReplication::TWorkerStats::EStatsKeys>(key)) {
    case NKikimrReplication::TWorkerStats::READ_TIME:
        ReadTime->Add(value);
        break;
    case NKikimrReplication::TWorkerStats::WRITE_TIME:
        WriteTime->Add(value);
        break;
    case NKikimrReplication::TWorkerStats::DECOMPRESS_ELAPSED_CPU:
        DecompressionCpuTime->Add(value);
        break;
    case NKikimrReplication::TWorkerStats::WRITE_BYTES:
        WriteBytes->Add(value);
        break;
    case NKikimrReplication::TWorkerStats::WRITE_ROWS:
        WriteRows->Add(value);
        break;
    case NKikimrReplication::TWorkerStats::WRITE_ERRORS:
        WriteErrors->Add(value);
        break;
    default:
        return false;
    }

    return true;
}

bool TTargetWithStream::CanDetachWithoutStream() const {
    if (GetReplication()->GetDesiredState() != TReplication::EState::Done) {
        return false;
    }

    if (GetStreamState() == EStreamState::Removing) {
        return false;
    }

    switch (GetDstState()) {
    case EDstState::Attaching:
    case EDstState::Paused:
    case EDstState::Alter:
    case EDstState::Done:
        return true;
    default:
        return false;
    }
}

void TTargetWithStream::Progress(const TActorContext& ctx) {
    auto replication = GetReplication();

    if (GetKind() == TReplication::ETargetKind::Topic
        && replication->GetState() == TReplication::EState::Removing)
    {
        switch (GetDstState()) {
        case EDstState::Alter:
        case EDstState::Removing:
            // Complete destination cleanup before removing the source consumer.
            TTargetBase::Progress(ctx);
            return;
        default:
            break;
        }
    }

    if (replication->GetState() == TReplication::EState::Removing
        && GetStreamState() == EStreamState::Removed)
    {
        Reset(StreamCreator);
        Reset(StreamRemover);
        if (GetDstState() != EDstState::Removing && GetDstState() != EDstState::Attaching) {
            if (HasWorkers()) {
                RemoveWorkers(ctx);
            } else {
                ctx.Send(ctx.SelfID, new TEvPrivate::TEvDropStreamResult(
                    replication->GetId(), GetId(), NYdb::TStatus(NYdb::EStatus::SUCCESS, {})));
            }
            return;
        }
    }

    if (CanDetachWithoutStream()) {
        Reset(StreamCreator);
        // Keep the stream metadata so a later DROP can clean up a stream whose
        // creation was already submitted when DONE was requested.
        TTargetBase::Progress(ctx);
        return;
    }

    // Source setup can return before destination progress, including while the
    // replication is initially PAUSED. Refresh retained source actors first.
    if (replication->GetYdbProxy()) {
        for (const auto& actor : {StreamCreator, StreamRemover}) {
            if (actor) {
                ctx.Send(actor, new TEvPrivate::TEvUpdateYdbProxy(replication->GetYdbProxy()));
            }
        }
    }

    switch (GetStreamState()) {
    case EStreamState::Creating:
        if (GetStreamName().empty() && !NameAssignmentInProcess) {
            ctx.Send(ctx.SelfID, new TEvPrivate::TEvAssignStreamName(replication->GetId(), GetId()));
            NameAssignmentInProcess = true;
        } else if (!StreamCreator && !replication->GetYdbProxy() && IsSchemaSync(replication->GetConfig())
            && replication->GetDesiredState() == TReplication::EState::Done
            && replication->GetState() != TReplication::EState::Removing)
        {
            if (!CreateCanceller) {
                YDB_LOG_WARN_CTX(ctx, "Source stream create cancelled: DONE has no source connection",
                    {"rid", replication->GetId()},
                    {"tid", GetId()},
                    {"srcPath", GetSrcPath()},
                    {"stream", GetStreamName()});
                CreateCanceller = ctx.SelfID;
                ctx.Send(ctx.SelfID, new TEvPrivate::TEvCreateStreamResult(
                    replication->GetId(), GetId(), NYdb::TStatus(NYdb::EStatus::CLIENT_CANCELLED, {})));
            }
        } else if (!StreamCreator) {
            if (GetKind() == TReplication::ETargetKind::Table && replication->IsDiscoveringTargets()
                && AppData()->FeatureFlags.GetEnableAsyncReplicationSchemaChanges())
            {
                return;
            }
            StreamCreator = ctx.Register(CreateStreamCreator(replication, GetId(), ctx));
        }
        return;
    case EStreamState::Removing:
        if (HasWorkers()) {
            RemoveWorkers(ctx);
        } else if (!StreamRemover && !replication->GetYdbProxy() && IsSchemaSync(replication->GetConfig())
            && replication->GetDesiredState() == TReplication::EState::Done
            && replication->GetState() != TReplication::EState::Removing)
        {
            YDB_LOG_WARN_CTX(ctx, "Source stream left behind: DONE has no source connection",
                {"rid", replication->GetId()},
                {"tid", GetId()},
                {"srcPath", GetSrcPath()},
                {"stream", GetStreamName()});
            ctx.Send(ctx.SelfID, new TEvPrivate::TEvDropStreamResult(
                replication->GetId(), GetId(), NYdb::TStatus(NYdb::EStatus::CLIENT_CANCELLED, {})));
        } else if (!StreamRemover) {
            StreamRemover = ctx.Register(CreateStreamRemover(replication, GetId(), ctx));
        }
        return;
    case EStreamState::Ready:
        if (!replication->GetYdbProxy() && replication->DrainsGlobalWrites() && GetDstState() == EDstState::Ready) {
            return;
        }
        if (!GetStreamCreatedAt() && (GetKind() == TReplication::ETargetKind::Table
            || (GetKind() == TReplication::ETargetKind::IndexTable && GetDstState() == EDstState::Ready)))
        {
            // Streams created before capability persistence need one read-only
            // description. Don't register a catalog reader before it is durable.
            if (!StreamCreator) {
                StreamCreator = ctx.Register(CreateStreamCreator(replication, GetId(), ctx, true));
            }
            if (GetDstState() == EDstState::Ready && RequiresStreamConfirmation()) {
                return;
            }
        }

        break;
    case EStreamState::Removed:
    case EStreamState::Error:
        break;
    }

    TTargetBase::Progress(ctx);
}

void TTargetWithStream::Shutdown(const TActorContext& ctx) {
    for (auto* x : TVector<TActorId*>{&StreamCreator, &StreamRemover}) {
        if (auto actorId = std::exchange(*x, {})) {
            ctx.Send(actorId, new TEvents::TEvPoison());
        }
    }
    CreateCanceller = {};

    TTargetBase::Shutdown(ctx);
}

void TTargetWithStream::SetStreamState(EStreamState value) {
    TTargetBase::SetStreamState(value);
    if (value == EStreamState::Ready) {
        StreamCreator = {};
    }
    if (value != EStreamState::Removing) {
        // A drop that ended, even in a failure kept for a retry: the next Removing starts a new remover.
        Reset(StreamRemover);
    }
}

bool TTargetWithStream::IsExpectedStreamCreator(const TActorId& actorId) const {
    return actorId && (actorId == StreamCreator || actorId == CreateCanceller);
}

TString TTargetWithStream::BuildStreamConsumerName() const {
    return ReplicationConsumerName;
}

TString TTargetWithStream::GetStreamPath() const {
    return BuildStreamPath();
}

void TTargetWithStream::WorkerStatusChanged(ui64, ui64) {
    // nop
}

bool TTargetWithStream::UpdateStats(ui64 workerId, const NKikimrReplication::TWorkerStats& newStats) {
    auto* stats = GetStatsImpl();
    auto* counters = GetCountersImpl();
    if (!stats && !counters) {
        return false;
    }

    if (!HasWorker(workerId)) {
        if (stats) {
            stats->RemoveWorker(workerId);
        }

        return false;
    }

    for (const auto& item : newStats.GetValues()) {
        if (stats) {
            stats->UpdateWithSingleStatsItem(workerId, item.GetKey(), item.GetValue());
        }
        if (counters) {
            counters->UpdateWithSingleStatsItem(workerId, item.GetKey(), item.GetValue());
        }
    }

    return true;
}

const TReplication::ITargetStats* TTargetWithStream::GetStats() {
    return GetStatsImpl();
}

TTargetWithStreamStats* TTargetWithStream::GetStatsImpl() {
    return Stats.get();
}

TTargetWithStreamCounters* TTargetWithStream::GetCountersImpl() {
    return Counters.get();
}

IActor* TTargetWithStream::CreateWorkerRegistar(const TActorContext& ctx) const {
    auto replication = GetReplication();
    const auto& config = replication->GetConfig();
    const auto* base = GetKind() == TReplication::ETargetKind::IndexTable && config.GetConsistencySettings().HasGlobal()
        ? replication->FindBaseTableTarget(*this) : nullptr;
    const auto replicaTableId = base ? base->GetDstPathId() : GetDstPathId();
    const bool confirmReplica = replicaTableId && (base || (GetKind() == TReplication::ETargetKind::Table
        && GetStreamSchemaChanges().value_or(false))) && AnyOf(replication->GetTargets(), [](const auto* sibling) {
            return sibling->GetKind() == TReplication::ETargetKind::SchemeObjectEvents
                && sibling->GetDstState() != TReplication::EDstState::Error;
        });

    return new TWorkerRegistar(ctx.SelfID, replication->GetYdbProxy(),
        config.GetSrcConnectionParams(), config.GetConsistencySettings(),
        replication->GetId(), *this, base, confirmReplica ? replication->GetPathId() : TPathId(),
        config.GetTransferSpecific().GetBatching(), replication->GetDatabase(), config.GetMetricsConfig(),
        replication->GetLocation());
}

void TTargetWithStream::SetLocation() {
    if (!Location) {
        Location = MakeHolder<NKikimrReplication::TReplicationLocationConfig>();
        Location->CopyFrom(GetReplication()->GetLocation());
    }
}

}
