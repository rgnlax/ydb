#include "logging.h"
#include "private_events.h"
#include "schema_sync.h"
#include "stream_creator.h"
#include "target_with_stream.h"
#include "util.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/backup/common/omit_backup.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/util/proto_duration.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>

#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>
#include <util/string/cast.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

struct TStreamCreationSettings {
    TDuration BootstrapRetentionPeriod;
    TDuration StreamRetentionPeriod;
    TDuration ConsumerAvailabilityPeriod;
    std::optional<TDuration> ResolvedTimestamps;
    bool NeedCreate;
    bool DescribeOnly;
    bool InitialScan;
    bool ConsumerImportant;
    bool EnableOmitBackupAttribute;
    bool SchemaChanges;
    bool SupportsTopicAutopartitioning;
    bool SupportsKeyRangeAutopartitioning;
    bool SupportsColumnConstraints;
    bool ExactSchemaVersions;
    bool SupportsTruncate;
    bool SupportsIndexReplacement;
    bool SupportsPrimaryKeyExtension;
    TString TableMoveRoot;
    TString CatalogTableIdentity;
};

class TStreamCreator: public TActorBootstrapped<TStreamCreator> {
    static constexpr TDuration RetryDelay = TDuration::Seconds(10);

    static NYdb::NTable::TChangefeedDescription MakeChangefeed(
            const TString& name,
            const TStreamCreationSettings& settings,
            NJson::TJsonMap attrs)
    {
        using namespace NYdb::NTable;

        if (settings.ExactSchemaVersions) {
            attrs["request_exact_schema_versions"] = true;
        }
        if (settings.SchemaChanges && settings.SupportsColumnConstraints) {
            attrs["supports_column_constraint_barriers"] = true;
            attrs["supports_sequence_path_id"] = true;
        }
        if (settings.SchemaChanges && settings.SupportsPrimaryKeyExtension) {
            attrs["supports_primary_key_extension"] = true;
        }
        if (settings.SupportsKeyRangeAutopartitioning) {
            attrs["supports_key_range_autopartitioning"] = true;
        }
        if (settings.TableMoveRoot) {
            attrs["table_move_root"] = settings.TableMoveRoot;
        }

        auto desc = TChangefeedDescription(name, EChangefeedMode::Updates, EChangefeedFormat::Json)
            .WithRetentionPeriod(settings.BootstrapRetentionPeriod)
            .AddAttribute("__async_replication", NJson::WriteJson(attrs, false));

        if (settings.EnableOmitBackupAttribute) {
            desc.AddAttribute(std::string(NBackup::OMIT_BACKUP_ATTRIBUTE), std::string(NBackup::OMIT_BACKUP_VALUE));
        }

        if (settings.InitialScan) {
            desc.WithInitialScan();
        }

        if (settings.SchemaChanges) {
            desc.WithSchemaChanges();
        }

        if (settings.ResolvedTimestamps) {
            desc
                .WithVirtualTimestamps()
                .WithResolvedTimestamps(*settings.ResolvedTimestamps);
        }

        return desc;
    }

    void RequestPermission() {
        Send(Parent, new TEvPrivate::TEvRequestCreateStream());
        Become(&TThis::StateRequestPermission);
    }

    STATEFN(StateRequestPermission) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateRequestPermission"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvAllowCreateStream, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvPrivate::TEvAllowCreateStream::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        CreateStream();
    }

    void CreateStream() {
        switch (Kind) {
        case TReplication::ETargetKind::Table:
        case TReplication::ETargetKind::IndexTable:
            Send(YdbProxy, new TEvYdbProxy::TEvAlterTableRequest(SrcPath, NYdb::NTable::TAlterTableSettings()
                .AppendAddChangefeeds(Changefeed)),
                0,
                ++RequestCookie);
            break;
        case TReplication::ETargetKind::Transfer:
        case TReplication::ETargetKind::Topic:
        case TReplication::ETargetKind::SchemeObjectEvents:
            return CreateConsumer();
        }

        Become(&TThis::StateCreateStream);
    }

    STATEFN(StateCreateStream) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateCreateStream"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvAlterTableResponse, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvYdbProxy::TEvAlterTableResponse::TPtr& ev) {
        if (ev->Cookie != RequestCookie) {
            return;
        }
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        auto& result = ev->Get()->Result;

        if (!result.IsSuccess()) {
            if (IsRetryableError(result)) {
                YDB_LOG_DEBUG("Retry CreateStream");
                return Retry();
            }

            YDB_LOG_ERROR("Error",
                {"status", result.GetStatus()},
                {"issues", result.GetIssues().ToOneLineString()});
            return Reply(std::move(result));
        } else {
            YDB_LOG_INFO("Success",
                {"issues", result.GetIssues().ToOneLineString()});
            return CreateConsumer();
        }
    }

    bool IsOwnedChangefeed() const {
        return Kind == TReplication::ETargetKind::Table
            || Kind == TReplication::ETargetKind::IndexTable;
    }

    bool RecoveringIndexStream() const {
        return DescribeOnly && Kind == TReplication::ETargetKind::IndexTable;
    }

    enum class ETopicOperation {
        CreateConsumer,
        ConfigureConsumer,
        SetRetention,
    };

    void AlterTopic(ETopicOperation operation) {
        TopicOperation = operation;
        NYdb::NTopic::TAlterTopicSettings settings;
        switch (operation) {
        case ETopicOperation::CreateConsumer: {
            auto& consumer = settings.BeginAddConsumer(SrcConsumerName);
            if (Kind == TReplication::ETargetKind::Topic) {
                consumer.Important(true);
                settings.BeginAlterAttributes().Add("_ydb_replication_consumer", SrcConsumerName);
            }
            if (Kind == TReplication::ETargetKind::SchemeObjectEvents) {
                consumer.Important(true);
            }
            if (IsOwnedChangefeed()) {
                consumer.Important(ConsumerImportant).AvailabilityPeriod(ConsumerAvailabilityPeriod);
            }
            break;
        }
        case ETopicOperation::ConfigureConsumer:
            settings.BeginAlterConsumer(SrcConsumerName)
                .SetImportant(ConsumerImportant)
                .SetAvailabilityPeriod(ConsumerAvailabilityPeriod);
            break;
        case ETopicOperation::SetRetention:
            settings.SetRetentionPeriod(StreamRetentionPeriod)
                .SetPartitionWriteSpeedBytesPerSecond(10_MB);
            break;
        }

        Send(YdbProxy, new TEvYdbProxy::TEvAlterTopicRequest(SrcStreamPath, settings), 0, ++RequestCookie);
        Become(&TThis::StateAlterTopic);
    }

    void CreateConsumer() {
        AlterTopic(ETopicOperation::CreateConsumer);
    }

    STATEFN(StateAlterTopic) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateAlterTopic"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvAlterTopicResponse, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvYdbProxy::TEvAlterTopicResponse::TPtr& ev) {
        if (ev->Cookie != RequestCookie) {
            return;
        }
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});
        auto& result = ev->Get()->Result;

        if (TopicOperation == ETopicOperation::CreateConsumer && result.GetStatus() == NYdb::EStatus::ALREADY_EXISTS) {
            if (IsOwnedChangefeed()) {
                // A previous attempt may have installed an ordinary or important
                // consumer. Reconcile its protection before shortening retention.
                return AlterTopic(ETopicOperation::ConfigureConsumer);
            }
            return Reply(NYdb::TStatus(NYdb::EStatus::SUCCESS, NYdb::NIssue::TIssues()));
        }

        if (!result.IsSuccess()) {
            if (IsRetryableError(result)) {
                YDB_LOG_DEBUG("Retry AlterTopic");
                return Retry();
            }

            YDB_LOG_ERROR("Error",
                {"status", result.GetStatus()},
                {"issues", result.GetIssues().ToOneLineString()});
            return Reply(std::move(result));
        }

        if (IsOwnedChangefeed() && TopicOperation != ETopicOperation::SetRetention) {
            // Keep the bootstrap retention until the consumer's protection
            // has been installed and confirmed by the source.
            return CheckConsumerExists(true);
        }

        Reply(std::move(result));
    }

    void CheckConsumerExists(bool verifySettings = false) {
        VerifyConsumerSettings = verifySettings;
        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTopicRequest(SrcStreamPath, {}), 0, ++RequestCookie);
        Become(&TThis::StateCheckConsumerExists);
    }

    STATEFN(StateCheckConsumerExists) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateCheckConsumerExists"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTopicResponse, Handle);
            hFunc(TEvYdbProxy::TEvDescribePathResponse, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvYdbProxy::TEvDescribeTopicResponse::TPtr& ev) {
        if (ev->Cookie != RequestCookie) {
            return;
        }
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            if (IsRetryableError(result)) {
                YDB_LOG_WARN("Error of resolving topic",
                    {"streamPath", SrcStreamPath},
                    {"ev", ev->Get()->ToString()},
                    {"outcome", "retry"});
                return Retry();
            }

            YDB_LOG_ERROR("Error of resolving topic",
                {"streamPath", SrcStreamPath},
                {"ev", ev->Get()->ToString()},
                {"outcome", "stop"});
            NYdb::NIssue::TIssues issues = result.GetIssues();
            return Reply(NYdb::TStatus(result.GetStatus(), std::move(issues)));
        }

        const auto& created = result.GetTopicDescription().GetCreationTimestamp();
        StreamCreatedAt = TRowVersion(created.PlanStep, created.TxId);
        const auto& consumers = result.GetTopicDescription().GetConsumers();
        const auto consumer = FindIf(consumers, [&](const auto& consumer) {
            return consumer.GetConsumerName() == SrcConsumerName;
        });

        if (DescribeOnly && (!RecoveringIndexStream() || consumer != consumers.end())) {
            return DescribeStreamIdentity();
        }

        if (consumer != consumers.end() && VerifyConsumerSettings) {
            if (consumer->GetImportant() != ConsumerImportant || consumer->GetAvailabilityPeriod() != ConsumerAvailabilityPeriod) {
                NYdb::NIssue::TIssues issues;
                issues.AddIssue("Source did not apply the replication consumer's availability policy");
                return Reply(NYdb::TStatus(NYdb::EStatus::PRECONDITION_FAILED, std::move(issues)));
            }
            return AlterTopic(ETopicOperation::SetRetention);
        }

        if (consumer != consumers.end()) {
            Reply(NYdb::TStatus(NYdb::EStatus::SUCCESS, NYdb::NIssue::TIssues()));
        } else {
            NYdb::NIssue::TIssues issues;
            issues.AddIssue(TStringBuilder() << "consumer '" << SrcConsumerName << "' does not exist");
            Reply(NYdb::TStatus(NYdb::EStatus::SCHEME_ERROR, std::move(issues)));
        }
    }

    void DescribeStreamIdentity() {
        if (StreamCreatedAt.Step && StreamCreatedAt.TxId) {
            return DescribeStreamTable();
        }
        Send(YdbProxy, new TEvYdbProxy::TEvDescribePathRequest(SrcStreamPath, {}), 0, ++RequestCookie);
        Become(&TThis::StateCheckConsumerExists);
    }

    void Handle(TEvYdbProxy::TEvDescribePathResponse::TPtr& ev) {
        if (ev->Cookie != RequestCookie) {
            return;
        }
        const auto& result = ev->Get()->Result;
        bool confirmed = false;
        if (result.IsSuccess()) {
            using EType = NYdb::NScheme::ESchemeEntryType;
            const auto& entry = result.GetEntry();
            if ((entry.Type == EType::Topic || entry.Type == EType::PqGroup)
                && (!StreamCreatedAt.TxId || StreamCreatedAt.TxId == entry.CreatedAt.TxId)
                && (!StreamCreatedAt.Step || StreamCreatedAt.Step == entry.CreatedAt.PlanStep))
            {
                StreamCreatedAt = TRowVersion(entry.CreatedAt.PlanStep, entry.CreatedAt.TxId);
                confirmed = true;
            }
        }
        if (((CatalogTableIdentity || SupportsIndexReplacement) && !StreamCreatedAt.TxId)
            || (RecoveringIndexStream() && (!confirmed || !StreamCreatedAt.TxId)))
        {
            if (!result.IsSuccess() && IsRetryableError(result)) {
                return Retry();
            }
            NYdb::NIssue::TIssues issues;
            issues.AddIssue("Source changefeed generation could not be verified");
            return Finish(NYdb::TStatus(NYdb::EStatus::PRECONDITION_FAILED, std::move(issues)));
        }
        if (Kind == TReplication::ETargetKind::IndexTable && !DescribeOnly) {
            return Finish(NYdb::TStatus(NYdb::EStatus::SUCCESS, NYdb::NIssue::TIssues()));
        }
        DescribeStreamTable();
    }

    void Reply(NYdb::TStatus&& status) {
        if (status.IsSuccess() && SupportsIndexReplacement && !StreamCreatedAt.TxId) {
            return DescribeStreamIdentity();
        }
        if (status.IsSuccess() && Kind == TReplication::ETargetKind::Table) {
            if (SupportsPrimaryKeyExtension || CatalogTableIdentity) {
                return DescribeStreamIdentity();
            }
            return DescribeStreamTable();
        }

        Finish(std::move(status));
    }

    void DescribeStreamTable() {
        // Creation can replay an existing stream after the feature flag has
        // changed. Record its actual capability, not the requested setting.
        const auto tablePath = RecoveringIndexStream() ? TString(ExtractParent(SrcStreamPath)) : SrcPath;
        Send(
            YdbProxy,
            new TEvYdbProxy::TEvDescribeTableRequest(tablePath, NYdb::NTable::TDescribeTableSettings()),
            0,
            ++RequestCookie);
        Become(&TThis::StateDescribeStreamTable);
    }

    STATEFN(StateDescribeStreamTable) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTableResponse, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
        if (ev->Cookie != RequestCookie) {
            return;
        }
        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            if (IsRetryableError(result)) {
                return Retry();
            }

            auto issues = result.GetIssues();
            return Finish(NYdb::TStatus(result.GetStatus(), std::move(issues)));
        }

        for (const auto& stream : result.GetTableDescription().GetChangefeedDescriptions()) {
            if (stream.GetName() == Changefeed.GetName()) {
                if (CatalogTableIdentity || RecoveringIndexStream()) {
                    // A legacy controller may have lost the feed timestamp. Do not
                    // learn a replacement's identity from the path alone on restart.
                    const auto created = NYdb::TProtoAccessor::GetProto(result.GetTableDescription()).self().created_at().tx_id();
                    const auto& attributes = stream.GetAttributes();
                    const auto marker = attributes.find("__async_replication");
                    NJson::TJsonValue attrs;
                    if ((CatalogTableIdentity && created && ToString(created) != CatalogTableIdentity)
                        || marker == attributes.end() || !NJson::ReadJsonFastTree(marker->second, &attrs) || !attrs.IsMap()
                        || attrs["id"].GetString() != ToString(ReplicationId) || attrs["path"].GetString() != DstPath)
                    {
                        NYdb::NIssue::TIssues issues;
                        issues.AddIssue("Source table or replication changefeed was replaced");
                        return Finish(NYdb::TStatus(NYdb::EStatus::PRECONDITION_FAILED, std::move(issues)));
                    }
                }
                if (ExactSchemaVersions) {
                    const auto& attributes = stream.GetAttributes();
                    const auto marker = attributes.find("__async_replication");
                    NJson::TJsonValue attrs;
                    if (!stream.GetSchemaChanges() || !stream.GetVirtualTimestamps() || !stream.GetResolvedTimestamps()
                        || marker == attributes.end()
                        || !NJson::ReadJsonFastTree(marker->second, &attrs) || !attrs.IsMap()
                        || !attrs["exact_schema_versions"].GetBoolean())
                    {
                        NYdb::NIssue::TIssues issues;
                        issues.AddIssue("Source changefeed did not acknowledge exact GLOBAL schema versions");
                        return Finish(NYdb::TStatus(NYdb::EStatus::PRECONDITION_FAILED, std::move(issues)));
                    }
                }
                return Finish(NYdb::TStatus(NYdb::EStatus::SUCCESS, NYdb::NIssue::TIssues()),
                    Kind == TReplication::ETargetKind::Table && stream.GetSchemaChanges());
            }
        }
        NYdb::NIssue::TIssues issues;
        issues.AddIssue(TStringBuilder() << "changefeed '" << Changefeed.GetName() << "' does not exist");
        Finish(NYdb::TStatus(NYdb::EStatus::SCHEME_ERROR, std::move(issues)));
    }

    void Retry() {
        Schedule(RetryDelay, new TEvents::TEvWakeup(RequestCookie));
    }

    void RetryCurrentOperation() {
        const auto state = CurrentStateFunc();
        if (state == &TThis::StateCreateStream) {
            CreateStream();
        } else if (state == &TThis::StateAlterTopic) {
            AlterTopic(TopicOperation);
        } else if (state == &TThis::StateCheckConsumerExists) {
            CheckConsumerExists(VerifyConsumerSettings);
        } else if (state == &TThis::StateDescribeStreamTable) {
            DescribeStreamTable();
        }
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag == RequestCookie) {
            RetryCurrentOperation();
        }
    }

    void Handle(TEvPrivate::TEvUpdateYdbProxy::TPtr& ev) {
        if (YdbProxy != ev->Get()->YdbProxy) {
            YdbProxy = ev->Get()->YdbProxy;
            // Keep the controller's existing scheme-operation permission. Only
            // replay the pending source operation, which may have committed.
            RetryCurrentOperation();
        }
    }

    void Finish(NYdb::TStatus&& status, bool schemaChanges = false) {
        auto result = MakeHolder<TEvPrivate::TEvCreateStreamResult>(ReplicationId, TargetId, std::move(status));
        result->SchemaChanges = schemaChanges;
        result->CreatedAt = StreamCreatedAt;
        Send(Parent, result.Release());
        PassAway();
    }

    void Cancel() {
        // Cancellation only releases the limiter; it must not change the
        // persisted stream state as a successful or failed creation would.
        Send(Parent, new TEvPrivate::TEvCancelCreateStream());
        PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_STREAM_CREATOR;
    }

    explicit TStreamCreator(
            const TActorId& parent,
            const TActorId& proxy,
            ui64 rid,
            ui64 tid,
            const TReplication::ITarget::IConfig::TPtr& config,
            const TString& streamName,
            const TString& streamPath,
            const TString& consumerName,
            const TStreamCreationSettings& settings)
        : Parent(parent)
        , YdbProxy(proxy)
        , ReplicationId(rid)
        , TargetId(tid)
        , Kind(config->GetKind())
        , SrcPath(config->GetSrcPath())
        , DstPath(config->GetDstPath())
        , CatalogTableIdentity(settings.CatalogTableIdentity)
        , SrcStreamPath(streamPath)
        , SrcConsumerName(consumerName)
        , Changefeed(MakeChangefeed(streamName, settings, NJson::TJsonMap{
            {"path", config->GetDstPath()},
            {"id", ToString(rid)},
            {"supports_truncate", settings.SupportsTruncate},
            {"supports_index_replacement", settings.SupportsIndexReplacement},
            // A schema barrier snapshots its partition membership, so topic
            // repartitioning is unsupported for schema-aware streams.
            {"supports_topic_autopartitioning", settings.SupportsTopicAutopartitioning && !settings.SchemaChanges},
        }))
        , ExactSchemaVersions(settings.ExactSchemaVersions)
        , StreamRetentionPeriod(settings.StreamRetentionPeriod)
        , ConsumerAvailabilityPeriod(settings.ConsumerAvailabilityPeriod)
        , ConsumerImportant(settings.ConsumerImportant)
        , NeedCreate(settings.NeedCreate)
        , DescribeOnly(settings.DescribeOnly)
        , SupportsPrimaryKeyExtension(settings.SupportsPrimaryKeyExtension)
        , SupportsIndexReplacement(settings.SupportsIndexReplacement)
        , LogPrefix(CreateActorLogPrefix("StreamCreator", ReplicationId, TargetId))
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        if (!DescribeOnly && IsOwnedChangefeed()
            && (StreamRetentionPeriod < TDuration::Seconds(1) || (!ConsumerImportant && !ConsumerAvailabilityPeriod)))
        {
            NYdb::NIssue::TIssues issues;
            issues.AddIssue("Replication stream retention must be at least one second and finite consumer availability must be positive");
            return Finish(NYdb::TStatus(NYdb::EStatus::BAD_REQUEST, std::move(issues)));
        }

        if (NeedCreate && !DescribeOnly) {
            RequestPermission();
        } else {
            CheckConsumerExists();
        }
    }

    STATEFN(StateBase) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateBase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvUpdateYdbProxy, Handle);
            sFunc(TEvents::TEvPoison, Cancel);
        }
    }

private:
    const TActorId Parent;
    TActorId YdbProxy;
    ui64 RequestCookie = 0;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const TReplication::ETargetKind Kind;
    const TString SrcPath;
    const TString DstPath;
    const TString CatalogTableIdentity;
    const TString SrcStreamPath;
    const TString SrcConsumerName;
    const NYdb::NTable::TChangefeedDescription Changefeed;
    const bool ExactSchemaVersions;
    const TDuration StreamRetentionPeriod;
    const TDuration ConsumerAvailabilityPeriod;
    const bool ConsumerImportant;
    ETopicOperation TopicOperation = ETopicOperation::CreateConsumer;
    bool VerifyConsumerSettings = false;
    TRowVersion StreamCreatedAt = TRowVersion::Min();
    const bool NeedCreate;
    const bool DescribeOnly;
    const bool SupportsPrimaryKeyExtension;
    const bool SupportsIndexReplacement;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

}; // TStreamCreator

IActor* CreateStreamCreator(TReplication* replication, ui64 targetId, const TActorContext& ctx, bool describeOnly) {
    const auto* target = replication->FindTarget(targetId);
    Y_ABORT_UNLESS(target);

    const auto& config = replication->GetConfig();
    const auto& consistency = config.GetConsistencySettings();
    const auto resolvedTimestamps = consistency.HasGlobal()
        ? std::make_optional(TDuration::MilliSeconds(consistency.GetGlobal().GetCommitIntervalMilliSeconds()))
        : std::nullopt;
    const bool needCreate = !config.HasTransferSpecific() || !config.GetTransferSpecific().GetTarget().HasConsumerName();
    const bool supportsTopicAutopartitioning = !consistency.HasGlobal() && AppData()->FeatureFlags.GetEnableTopicAutopartitioningForReplication();
    const bool supportsKeyRangeAutopartitioning = consistency.HasGlobal() && !target->IsIndexBuild()
        && AppData()->FeatureFlags.GetEnableCdcKeyRangePartitioning();
    const bool schemaChanges = AppData()->FeatureFlags.GetEnableAsyncReplicationSchemaChanges();
    const bool supportsColumnConstraints = target->GetKind() == TReplication::ETargetKind::Table
        && replication->CanReplicateColumnConstraints();
    const bool initialScan = config.GetInitialScan() || target->IsIndexBuild();
    TString tableMoveRoot;
    if (IsSchemaSync(config) && consistency.HasRow() && initialScan && !target->IsIndexBuild()
        && target->GetKind() == TReplication::ETargetKind::Table && AppData()->FeatureFlags.GetEnableSchemeObjectEvents())
    {
        for (const auto& mapping : config.GetSpecific().GetTargets()) {
            const auto root = CanonizePath(mapping.GetSrcPath());
            if (root.size() > tableMoveRoot.size() && target->GetSrcPath().StartsWith(root + "/")) {
                tableMoveRoot = root;
            }
        }
    }
    const bool consumerImportant = !config.HasTransferSpecific() && config.GetAvailabilityPeriod().HasUnlimited();
    // Preserve the cluster-wide finite window for legacy configurations without a policy.
    const auto consumerAvailabilityPeriod = consumerImportant ? TDuration::Zero()
        : config.GetAvailabilityPeriod().HasDuration() ? GetDuration(config.GetAvailabilityPeriod().GetDuration())
        : TDuration::Seconds(AppData()->ReplicationConfig.GetConsumerAvailabilityPeriodSeconds());

    const bool hasObjectEvents = schemaChanges
        && (IsSchemaSync(config) || config.GetNestedTableOnly() || AppData()->FeatureFlags.GetEnableAsyncReplicationTableOwnership())
        && AnyOf(replication->GetTargets(), [](const auto* item) {
            return item->GetKind() == TReplication::ETargetKind::SchemeObjectEvents
                && item->GetDstState() != TReplication::EDstState::Error;
        });

    const bool ownedRowTable = hasObjectEvents && !consistency.HasGlobal() && target->GetKind() == TReplication::ETargetKind::Table;
    const bool supportsIndexReplacement = hasObjectEvents && consistency.HasGlobal()
        && (target->GetKind() == TReplication::ETargetKind::Table || target->GetKind() == TReplication::ETargetKind::IndexTable);

    const auto* object = IsSchemaSync(config) && target->GetKind() == TReplication::ETargetKind::Table
        ? replication->GetSchemaSync().FindByTargetId(targetId) : nullptr;
    return new TStreamCreator(ctx.SelfID, replication->GetYdbProxy(),
        replication->GetId(), target->GetId(),
        target->GetConfig(), target->GetStreamName(), target->GetStreamPath(), target->GetStreamConsumerName(),
        TStreamCreationSettings{
            .BootstrapRetentionPeriod = TDuration::Seconds(AppData()->ReplicationConfig.GetRetentionPeriodSeconds()),
            .StreamRetentionPeriod = TDuration::Seconds(AppData()->ReplicationConfig.GetStreamRetentionPeriodSeconds()),
            .ConsumerAvailabilityPeriod = consumerAvailabilityPeriod,
            .ResolvedTimestamps = resolvedTimestamps,
            .NeedCreate = needCreate,
            .DescribeOnly = describeOnly,
            .InitialScan = initialScan,
            .ConsumerImportant = consumerImportant,
            .EnableOmitBackupAttribute = AppData()->ReplicationConfig.GetEnableOmitBackupAttribute(),
            .SchemaChanges = schemaChanges,
            .SupportsTopicAutopartitioning = supportsTopicAutopartitioning,
            .SupportsKeyRangeAutopartitioning = supportsKeyRangeAutopartitioning,
            .SupportsColumnConstraints = supportsColumnConstraints,
            .ExactSchemaVersions = replication->HasExactSchemaVersions() && target->GetKind() == TReplication::ETargetKind::Table,
            .SupportsTruncate = ownedRowTable,
            .SupportsIndexReplacement = supportsIndexReplacement,
            .SupportsPrimaryKeyExtension = ownedRowTable,
            .TableMoveRoot = std::move(tableMoveRoot),
            .CatalogTableIdentity = object ? object->SrcIdentity : TString(),
        });
}

IActor* CreateStreamCreator(const TActorId& parent, const TActorId& proxy, ui64 rid, ui64 tid,
        const TReplication::ITarget::IConfig::TPtr& config,
        const TString& streamName, const TString& streamPath, const TString& consumerName, const TDuration& retentionPeriod,
        const std::optional<TDuration>& resolvedTimestamps,
        bool supportsTopicAutopartitioning, bool needCreate, bool schemaChanges, bool initialScan, bool describeOnly,
        TDuration streamRetentionPeriod, TDuration consumerAvailabilityPeriod, bool consumerImportant, bool enableOmitBackupAttribute,
        bool supportsKeyRangeAutopartitioning, bool supportsColumnConstraints, bool exactSchemaVersions, bool supportsTruncate, const TString& tableMoveRoot, bool supportsIndexReplacement)
{
    return new TStreamCreator(parent, proxy, rid, tid, config, streamName, streamPath, consumerName,
        TStreamCreationSettings{
            .BootstrapRetentionPeriod = retentionPeriod,
            .StreamRetentionPeriod = streamRetentionPeriod,
            .ConsumerAvailabilityPeriod = consumerAvailabilityPeriod,
            .ResolvedTimestamps = resolvedTimestamps,
            .NeedCreate = needCreate,
            .DescribeOnly = describeOnly,
            .InitialScan = initialScan,
            .ConsumerImportant = consumerImportant,
            .EnableOmitBackupAttribute = enableOmitBackupAttribute,
            .SchemaChanges = schemaChanges,
            .SupportsTopicAutopartitioning = supportsTopicAutopartitioning,
            .SupportsKeyRangeAutopartitioning = supportsKeyRangeAutopartitioning,
            .SupportsColumnConstraints = supportsColumnConstraints,
            .ExactSchemaVersions = exactSchemaVersions,
            .SupportsTruncate = supportsTruncate,
            .SupportsIndexReplacement = supportsIndexReplacement,
            .SupportsPrimaryKeyExtension = false,
            .TableMoveRoot = tableMoveRoot,
            .CatalogTableIdentity = {},
        });
}

}
