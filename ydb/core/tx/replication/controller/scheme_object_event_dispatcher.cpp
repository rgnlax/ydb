#include "logging.h"
#include "private_events.h"
#include "schema.h"
#include "schema_sync.h"
#include "scheme_object_event_dispatcher.h"
#include "scheme_object_event_handlers.h"
#include "target_scheme_object_events.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/kesus/tablet/events.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/protos/subdomains.pb.h>
#include <ydb/core/scheme_object_events/database.h>
#include <ydb/core/scheme_object_events/events.h>
#include <ydb/core/tx/replication/service/classifier.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/naming_conventions/scheme_object_names.h>

#include <util/digest/city.h>
#include <util/generic/algorithm.h>
#include <util/string/builder.h>

#include <algorithm>
#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using namespace NSchemeShard;

std::optional<ui64> GetTableBarrierTxId(const NKikimrSchemeObjectEvents::TEvent& event) {
    using TEvent = NKikimrSchemeObjectEvents::TEvent;
    switch (event.GetChangeCase()) {
    case TEvent::kTableTruncated:
        return event.GetTableTruncated().GetBarrierTxId();
    case TEvent::kColumnConstraintsChanged:
        return event.GetColumnConstraintsChanged().GetBarrierTxId();
    case TEvent::kPrimaryKeyExtended:
        return event.GetPrimaryKeyExtended().GetBarrierTxId();
    case TEvent::kChangefeedCreated:
        return event.GetChangefeedCreated().GetBarrierTxId();
    case TEvent::kChangefeedAltered:
        return event.GetChangefeedAltered().GetBarrierTxId();
    case TEvent::kChangefeedDropped:
        return event.GetChangefeedDropped().GetBarrierTxId();
    case TEvent::kIndexCreated:
        return event.GetIndexCreated().GetBarrierTxId();
    case TEvent::kIndexDropped:
        return event.GetIndexDropped().GetBarrierTxId();
    default:
        return std::nullopt;
    }
}

namespace {

using TProducersTable = TControllerSchema::SchemeObjectEventProducers;
using TPathsTable = TControllerSchema::SchemeObjectEventPaths;
using TCatalogGuard = TSchemeObjectEventDispatcher::TCatalogGuard;
using TDecision = TSchemeObjectEventDispatcher::TDecision;
using EAction = TSchemeObjectEventDispatcher::EAction;
namespace TEvConsole = NConsole::TEvConsole;

bool IsDatabaseChange(const NKikimrSchemeObjectEvents::TEvent& event) {
    return event.HasDatabaseSettingsChanged() || event.HasDatabaseGrantsAltered()
        || event.HasDatabaseOwnerAltered() || event.HasDatabaseUserAttributesAltered();
}

bool IsPathMetadata(const NKikimrSchemeObjectEvents::TEvent& event) {
    return event.HasGrantsAltered() || event.HasOwnerAltered() || event.HasUserAttributesAltered();
}

ui64 ResourceId(const NKikimrSchemeObjectEvents::TEvent& event) {
    switch (event.GetChangeCase()) {
    case NKikimrSchemeObjectEvents::TEvent::kRateLimiterResourceCreated:
        return event.GetRateLimiterResourceCreated().GetResourceId();
    case NKikimrSchemeObjectEvents::TEvent::kRateLimiterResourceAltered:
        return event.GetRateLimiterResourceAltered().GetResourceId();
    case NKikimrSchemeObjectEvents::TEvent::kRateLimiterResourceDropped:
        return event.GetRateLimiterResourceDropped().GetResourceId();
    default:
        return 0;
    }
}

bool IsIndexEvent(const NKikimrSchemeObjectEvents::TEvent& event) {
    return event.HasIndexCreated() || event.HasIndexDropped() || event.HasIndexRenamed() || event.HasIndexAltered();
}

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
        if (Event.HasDatabaseCreated() || Event.HasDatabaseDropped() || IsDatabaseChange(Event)) {
            auto request = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(ReplicationPathId);
            Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), SchemeShardId, true));
            Become(&TThis::StateDatabasePrincipal);
            return;
        }
        DescribeDst();
    }

    STATEFN(StateDatabasePrincipal) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, ResolveDatabasePrincipal);
        default:
            return StateBase(ev);
        }
    }

    void ResolveDatabasePrincipal(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto& record = ev->Get()->GetRecord();
        const auto& self = record.GetPathDescription().GetSelf();
        if (record.GetStatus() != NKikimrScheme::StatusSuccess || self.GetPathType() != NKikimrSchemeOp::EPathTypeReplication
            || self.GetSchemeshardId() != ReplicationPathId.OwnerId || self.GetPathId() != ReplicationPathId.LocalPathId
            || !self.GetOwner())
        {
            return Fail(NKikimrScheme::StatusPreconditionFailed, "Cannot verify the database replication principal");
        }
        DatabasePrincipal = self.GetOwner();
        const NACLib::TUserToken token(DatabasePrincipal, TVector<TString>());
        if (!IsAdministrator(AppData(), &token)) {
            return Fail(NKikimrScheme::StatusPreconditionFailed, "Database replication owner is not a cluster administrator");
        }
        DatabaseUserToken = token.SerializeAsString();
        if (Event.HasDatabaseCreated() || Event.HasDatabaseDropped()) {
            return ApplyDatabase();
        }
        DescribeDst();
    }

    TString DatabaseOwner(const NKikimrProto::TPathID& source) const {
        return TStringBuilder() << ReplicationPathId.OwnerId << ':' << ReplicationPathId.LocalPathId
            << ':' << MakeConsoleID() << ':' << source.GetOwnerId() << ':' << source.GetLocalId()
            << ':' << SourceEndpoint.size() << ':' << SourceEndpoint << ':' << DatabasePrincipal;
    }

    void ApplyDatabase() {
        auto operation = Handler.BuildOperation(Event, DstPath, {});
        if (const auto error = MapDatabaseResources(AppData()->ReplicationConfig, SourceEndpoint, Event, DstPath, operation)) {
            return Fail(NKikimrScheme::StatusPreconditionFailed, error);
        }
        auto request = MakeHolder<TEvConsole::TEvReplicateDatabaseRequest>();
        request->Record.SetUserToken(DatabaseUserToken);
        request->Record.SetReplicationOwner(DatabaseOwner(Event.GetEntity().GetPath().GetPathId()));
        if (Event.HasDatabaseCreated()) {
            if (Event.GetDatabaseCreated().HasSharedDatabaseId()) {
                request->Record.SetExpectedSharedReplicationOwner(DatabaseOwner(Event.GetDatabaseCreated().GetSharedDatabaseId()));
            }
            *request->Record.MutableCreate() = std::move(std::get<Ydb::Cms::CreateDatabaseRequest>(operation));
        } else {
            *request->Record.MutableRemove() = std::move(std::get<Ydb::Cms::RemoveDatabaseRequest>(operation));
        }
        SendDatabaseRequest(std::move(request));
    }

    void SendDatabaseRequest(THolder<TEvConsole::TEvReplicateDatabaseRequest> request) {
        if (OperationShard != SchemeShardId && OperationShard != MakeConsoleID()) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(OperationShard));
        }
        OperationShard = MakeConsoleID();
        DatabaseOperationId.clear();
        // Keep the same timer sequence as the preceding SchemeShard operation.
        // Its delayed wakeup must not time out the Console request.
        Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), OperationShard, true));
        Schedule(TDuration::Seconds(30), new TEvents::TEvWakeup(++ReplyTimer));
        Become(&TThis::StateDatabase);
    }

    STATEFN(StateDatabase) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvConsole::TEvReplicateDatabaseResponse, Handle);
            hFunc(TEvConsole::TEvGetOperationResponse, Handle);
            hFunc(TEvents::TEvWakeup, PollDatabaseOperation);
        default:
            return StateBase(ev);
        }
    }

    void PollDatabaseOperation(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag != ReplyTimer) {
            return;
        }
        if (DatabaseOperationId.empty()) {
            return Fail(NKikimrScheme::StatusPreconditionFailed, "Console did not confirm support for database replication");
        }
        auto request = MakeHolder<TEvConsole::TEvGetOperationRequest>();
        request->Record.SetUserToken(DatabaseUserToken);
        request->Record.MutableRequest()->set_id(DatabaseOperationId);
        Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), OperationShard, true));
        Schedule(TDuration::Seconds(30), new TEvents::TEvWakeup(++ReplyTimer));
    }

    void Handle(TEvConsole::TEvReplicateDatabaseResponse::TPtr& ev) {
        const auto& operation = ev->Get()->Record.GetResponse().operation();
        if (Event.HasDatabaseDropped() && operation.ready() && operation.status() == Ydb::StatusIds::NOT_FOUND) {
            return Reply(NKikimrScheme::StatusSuccess);
        }
        FinishDatabaseOperation(operation);
    }

    void Handle(TEvConsole::TEvGetOperationResponse::TPtr& ev) {
        FinishDatabaseOperation(ev->Get()->Record.GetResponse().operation());
    }

    void FinishDatabaseOperation(const Ydb::Operations::Operation& operation) {
        if (!operation.ready() && !operation.id().empty()) {
            DatabaseOperationId = operation.id();
            Schedule(RetryInterval, new TEvents::TEvWakeup(++ReplyTimer));
            return;
        }
        if (operation.status() == Ydb::StatusIds::SUCCESS) {
            return Reply(NKikimrScheme::StatusSuccess);
        }
        if (operation.status() == Ydb::StatusIds::UNAVAILABLE || operation.status() == Ydb::StatusIds::OVERLOADED) {
            return Retry();
        }
        TStringBuilder reason;
        reason << "Database operation failed at Console with status " << operation.status();
        if (operation.status() == Ydb::StatusIds::UNAUTHORIZED) {
            // Console administration and the ACL on the resolved scheme path
            // are separate checks. Preserve the denied principal and path.
            for (const auto& issue : operation.issues()) {
                if (!issue.message().empty()) {
                    reason << ", " << issue.message();
                }
            }
            return Fail(NKikimrScheme::StatusAccessDenied, reason);
        }
        Fail(NKikimrScheme::StatusPreconditionFailed, reason);
    }

    TString ObjectPath() const {
        if (Event.HasTransferCreated()) {
            return TString(ExtractParent(DstPath)) + "/" + Event.GetTransferCreated().GetDestination();
        }
        if (Event.HasChangefeedDropped()) {
            return DstPath + "/" + Event.GetChangefeedDropped().GetName() + "/streamImpl";
        }
        if (Event.HasChangefeedAltered()) {
            return DstPath + "/" + Event.GetChangefeedAltered().GetName() + "/streamImpl";
        }
        if (Event.HasResourcePoolDropped()) {
            return DstPath + "/.metadata/workload_manager/pools/" + Event.GetResourcePoolDropped().GetName();
        }
        if (Event.HasResourcePoolAltered()) {
            return DstPath + "/.metadata/workload_manager/pools/" + Event.GetResourcePoolAltered().GetName();
        }
        if (Event.HasBackupCollectionDropped()) {
            return DstPath + "/.backups/collections/" + Event.GetBackupCollectionDropped().GetName();
        }
        if (Event.HasSysViewDropped()) {
            return DstPath + "/.sys/" + Event.GetSysViewDropped().GetName();
        }
        return DstPath;
    }

    void SetDatabaseSource(NKikimrSchemeOp::TReplicateDatabase& guard) const {
        const auto& source = Event.GetEntity().GetPath();
        guard.MutableSourceId()->CopyFrom(source.GetPathId());
        guard.SetSourceDatabase(source.GetPath());
        guard.SetSourceEndpoint(SourceEndpoint);
    }

    void DescribeDst() {
        if (OperationShard != SchemeShardId) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(OperationShard));
            OperationShard = SchemeShardId;
        }
        auto request = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(ObjectPath());
        if (IsDatabaseChange(Event)) {
            if (Event.GetProducerId() == MakeConsoleID()) {
                request->Record.SetExpectedDatabaseReplicationOwner(DatabaseOwner(Event.GetEntity().GetPath().GetPathId()));
            } else {
                SetDatabaseSource(*request->Record.MutableExpectedDatabaseMapping());
            }
        }
        if (Event.HasChangefeedAltered() || Event.HasChangefeedDropped() || Event.HasIndexAltered()) {
            request->Record.MutableOptions()->SetShowPrivateTable(true);
        }
        Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), SchemeShardId, true));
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
        if (Accepted) {
            if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
                return Fail(record.GetStatus(), record.GetReason());
            }
            const auto& table = record.GetPathDescription().GetSelf();
            if (table.GetCreateTxId() != TxId || table.GetSchemeshardId() != SchemeShardId
                || !table.GetPathId() || table.GetPathType() != NKikimrSchemeOp::EPathTypeColumnTable)
            {
                return Fail(NKikimrScheme::StatusPreconditionFailed, "Unexpected column table after creation");
            }
            ChangedPathId = table.GetPathId();
            return Reply(NKikimrScheme::StatusSuccess);
        }
        if (IsDatabaseChange(Event) && record.GetStatus() == NKikimrScheme::StatusSuccess) {
            if (!record.GetDatabaseReplicationOwnerConfirmed()) {
                return Fail(NKikimrScheme::StatusPreconditionFailed, "Destination database owner or generation does not match");
            }
            const auto root = AppData()->DomainsInfo->GetDomain()->SchemeRoot;
            if ((Event.HasDatabaseSettingsChanged() || Event.HasDatabaseUserAttributesAltered())
                && OperationShard == SchemeShardId && SchemeShardId != root)
            {
                const auto& domain = record.GetPathDescription().GetDomainDescription().GetDomainKey();
                if (domain.GetSchemeShard() != root || !domain.GetPathId()) {
                    return Fail(NKikimrScheme::StatusPreconditionFailed, "Expected an identified tenant database");
                }
                auto request = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(DstPath);
                auto& guard = *request->Record.MutableExpectedDatabaseMapping();
                SetDatabaseSource(guard);
                TPathId(root, domain.GetPathId()).ToProto(guard.MutableDestinationId());
                OperationShard = root;
                Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), OperationShard, true));
                return;
            }
        }
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusSuccess:
        case NKikimrScheme::StatusPathDoesNotExist:
            return Propose(record.GetPathDescription(), record.GetStatus() == NKikimrScheme::StatusSuccess);
        default:
            return Fail(record.GetStatus(), record.GetReason());
        }
    }

    void ApplyResource(const NKikimrSchemeOp::TPathDescription& dst, TObjectOperation& operation) {
        OperationShard = dst.GetKesus().GetKesusTabletId();
        if (!OperationShard || !ExpectedNodeId || dst.GetSelf().GetPathId() != ExpectedNodeId
            || dst.GetSelf().GetSchemeshardId() != SchemeShardId || !Event.GetProducerId() || !ResourceId(Event))
        {
            return Fail(NKikimrScheme::StatusPreconditionFailed, "Unknown coordination node or rate limiter resource");
        }
        if (auto* add = std::get_if<NKikimrKesus::TEvAddQuoterResource>(&operation)) {
            Send(PipeCache, new TEvPipeCache::TEvForward(new NKesus::TEvKesus::TEvAddQuoterResource(*add), OperationShard, true));
        } else if (!ExpectedPathId) {
            return Fail(NKikimrScheme::StatusPreconditionFailed, "Unowned rate limiter resource");
        } else if (auto* update = std::get_if<NKikimrKesus::TEvUpdateQuoterResource>(&operation)) {
            update->MutableResource()->SetResourceId(ExpectedPathId);
            Send(PipeCache, new TEvPipeCache::TEvForward(new NKesus::TEvKesus::TEvUpdateQuoterResource(*update), OperationShard, true));
        } else {
            auto& drop = std::get<NKikimrKesus::TEvDeleteQuoterResource>(operation);
            drop.SetResourceId(ExpectedPathId);
            Send(PipeCache, new TEvPipeCache::TEvForward(new NKesus::TEvKesus::TEvDeleteQuoterResource(drop), OperationShard, true));
        }
        Become(&TThis::StateResource);
    }

    STATEFN(StateResource) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NKesus::TEvKesus::TEvAddQuoterResourceResult, Handle);
            hFunc(NKesus::TEvKesus::TEvUpdateQuoterResourceResult, Handle);
            hFunc(NKesus::TEvKesus::TEvDeleteQuoterResourceResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void FinishResource(const NKikimrKesus::TKesusError& error) {
        if (error.GetStatus() == Ydb::StatusIds::SUCCESS) {
            return Reply(NKikimrScheme::StatusSuccess);
        }
        Fail(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
            << "Rate limiter change failed at tablet " << OperationShard << " with status " << error.GetStatus());
    }

    void Handle(NKesus::TEvKesus::TEvAddQuoterResourceResult::TPtr& ev) {
        const auto& result = ev->Get()->Record;
        if (result.GetError().GetStatus() == Ydb::StatusIds::SUCCESS) {
            ChangedPathId = result.GetResourceId();
        }
        FinishResource(result.GetError());
    }

    void Handle(NKesus::TEvKesus::TEvUpdateQuoterResourceResult::TPtr& ev) {
        FinishResource(ev->Get()->Record.GetError());
    }

    void Handle(NKesus::TEvKesus::TEvDeleteQuoterResourceResult::TPtr& ev) {
        ChangedPathId = 0;
        const auto& error = ev->Get()->Record.GetError();
        if (error.GetStatus() == Ydb::StatusIds::NOT_FOUND) {
            return Reply(NKikimrScheme::StatusSuccess);
        }
        FinishResource(error);
    }

    bool MatchesCatalogPath(const NKikimrSchemeOp::TPathDescription& dst) const {
        if (dst.GetSelf().GetPathId() != Catalog->PathId.LocalPathId
            || dst.GetSelf().GetSchemeshardId() != Catalog->PathId.OwnerId)
        {
            return false;
        }
        if (Catalog->MirrorConsumer) {
            const auto& config = dst.GetPersQueueGroup().GetPQTabletConfig();
            return config.GetReplicationSourceConsumer() == Catalog->MirrorConsumer
                && config.GetPartitionConfig().GetMirrorFrom().GetConsumer() == Catalog->MirrorConsumer;
        }
        const auto& config = dst.GetTable().GetReplicationConfig();
        const bool owned = config.HasOwnerPathId()
            ? TPathId::FromProto(config.GetOwnerPathId()) == ReplicationPathId
            : Catalog->AllowMissingOwner;
        return owned && config.GetMode() == NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY;
    }

    bool GuardCatalogPath(NKikimrSchemeOp::TModifyScheme& tx, const NKikimrSchemeOp::TPathDescription& dst) const {
        if (!Catalog) {
            return true;
        }
        if (!Catalog->PathId) {
            return !dst.HasTable() && !dst.HasPersQueueGroup();
        }
        auto& fence = *tx.AddApplyIf();
        fence.SetPathId(Catalog->PathId.LocalPathId);
        fence.SetPathOwnerId(Catalog->PathId.OwnerId);
        if (Event.HasChangefeedAltered() || Event.HasChangefeedDropped()) {
            return true;
        }
        fence.SetPathVersion(dst.GetSelf().GetPathVersion());
        return MatchesCatalogPath(dst);
    }

    void ApplyClassifier(NKikimrSchemeObjectEvents::TApplyClassifier& request) {
        auto apply = MakeHolder<TEvApplyClassifier>();
        Session.Worker.Serialize(*request.MutableWorker());
        request.MutableController()->SetTabletId(Session.ControllerId);
        request.MutableController()->SetGeneration(Session.Generation);
        ReplicationPathId.ToProto(request.MutableReplication());
        apply->Record.Swap(&request);
        Send(MakeReplicationServiceId(Session.NodeId), apply.Release(), IEventHandle::FlagTrackDelivery);
        Schedule(TDuration::Seconds(30), new TEvents::TEvWakeup());
        Become(&TThis::StateClassifier);
    }

    STATEFN(StateClassifier) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvApplyClassifierResult, Handle);
        case TEvents::TEvUndelivered::EventType:
        case TEvents::TEvWakeup::EventType:
            return Reply(NKikimrScheme::StatusNotAvailable);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvApplyClassifierResult::TPtr& ev) {
        if (ev->Sender.NodeId() != Session.NodeId) {
            return;
        }
        const auto& result = ev->Get()->Record;
        if (result.GetRetry()) {
            return Reply(NKikimrScheme::StatusNotAvailable);
        }
        if (result.HasError()) {
            return Fail(NKikimrScheme::StatusPreconditionFailed, result.GetError());
        }
        Reply(NKikimrScheme::StatusSuccess);
    }

    bool PrepareIndexOperation(const NKikimrSchemeOp::TPathDescription& dst, NKikimrSchemeOp::TModifyScheme& tx) {
        const auto& config = dst.GetTable().GetReplicationConfig();
        if (!dst.HasTable() || !ExpectedPathId || dst.GetSelf().GetPathId() != ExpectedPathId
            || dst.GetSelf().GetSchemeshardId() != SchemeShardId || !config.HasOwnerPathId()
            || TPathId::FromProto(config.GetOwnerPathId()) != ReplicationPathId
            || config.GetMode() != NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY)
        {
            Fail(NKikimrScheme::StatusPreconditionFailed, "Expected an owned replica table for an index change");
            return false;
        }
        tx.AddApplyIf()->SetPathId(ExpectedPathId);

        const auto findIndex = [&](const TString& name) -> const NKikimrSchemeOp::TIndexDescription* {
            for (const auto& index : dst.GetTable().GetTableIndexes()) {
                if (index.GetName() == name) {
                    return &index;
                }
            }
            return nullptr;
        };
        if (Event.HasIndexCreated()) {
            const auto& definition = Event.GetIndexCreated().GetDefinition();
            const auto* index = findIndex(definition.GetName());
            if (index) {
                if (index->GetType() == definition.GetType() && index->GetState() == NKikimrSchemeOp::EIndexStateReady
                    && std::equal(index->GetKeyColumnNames().begin(), index->GetKeyColumnNames().end(),
                        definition.GetKeyColumnNames().begin(), definition.GetKeyColumnNames().end())
                    && std::equal(index->GetDataColumnNames().begin(), index->GetDataColumnNames().end(),
                        definition.GetDataColumnNames().begin(), definition.GetDataColumnNames().end())
                    && index->GetBloomFilterDescription().GetFalsePositiveProbability()
                        == definition.GetBloomFilterDescription().GetFalsePositiveProbability())
                {
                    Reply(NKikimrScheme::StatusSuccess);
                } else {
                    Fail(NKikimrScheme::StatusPreconditionFailed, "Destination index conflicts with the source definition");
                }
                return false;
            }
            if (definition.GetType() != NKikimrSchemeOp::EIndexTypeLocalBloomFilter
                || !definition.KeyColumnNamesSize() || !definition.HasBloomFilterDescription())
            {
                Fail(NKikimrScheme::StatusPreconditionFailed, "Creating a global index requires a matching CDC barrier");
                return false;
            }
            ReplicationPathId.ToProto(tx.MutableExpectedReplicationOwnerPathId());
            return true;
        }

        const auto& name = Event.HasIndexDropped() ? Event.GetIndexDropped().GetName()
            : Event.HasIndexRenamed() ? Event.GetIndexRenamed().GetName() : Event.GetIndexAltered().GetName();
        const auto type = Event.HasIndexDropped() ? Event.GetIndexDropped().GetType()
            : Event.HasIndexRenamed() ? Event.GetIndexRenamed().GetType() : Event.GetIndexAltered().GetType();
        const auto* index = findIndex(name);
        if (!index && type == NKikimrSchemeOp::EIndexTypeGlobalAsync
            && !AppData()->FeatureFlags.GetEnableAsyncIndexReplication())
        {
            Reply(NKikimrScheme::StatusSuccess);
            return false;
        }
        if (!index && Event.HasIndexDropped()) {
            Reply(NKikimrScheme::StatusSuccess);
            return false;
        }
        if (!index && Event.HasIndexRenamed()) {
            const auto* renamed = findIndex(Event.GetIndexRenamed().GetNewName());
            if (renamed && renamed->GetType() == type && renamed->GetState() == NKikimrSchemeOp::EIndexStateReady) {
                Reply(NKikimrScheme::StatusSuccess);
                return false;
            }
        }
        if (!index || index->GetType() != type || !index->GetLocalPathId() || index->GetPathOwnerId() != SchemeShardId
            || (Event.HasIndexDropped() && type != NKikimrSchemeOp::EIndexTypeLocalBloomFilter))
        {
            Fail(NKikimrScheme::StatusPreconditionFailed, "Destination index does not match the requested change");
            return false;
        }
        if (index->GetState() != NKikimrSchemeOp::EIndexStateReady) {
            Retry();
            return false;
        }

        tx.AddApplyIf()->SetPathId(index->GetLocalPathId());
        ReplicationPathId.ToProto(tx.MutableExpectedReplicationOwnerPathId());
        return true;
    }

    void CheckTopicVersion(const NKikimrSchemeOp::TPathDescription& dst, bool exists) {
        if (!Event.GetVersion() || !Event.GetEntity().GetPath().GetCreateTxId()) {
            return Fail(NKikimrScheme::StatusPreconditionFailed, "Missing source topic version or identity");
        }
        if (!exists || !Catalog->MirrorConsumer || !MatchesCatalogPath(dst)) {
            return Fail(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                << "Destination topic is not the expected mirror " << DstPath);
        }
        const auto& config = dst.GetPersQueueGroup().GetPQTabletConfig();
        const auto& source = config.GetAfterReplicationConfig().GetSourcePathId();
        const auto& expected = Event.GetEntity().GetPath().GetPathId();
        const bool knownGeneration = source.GetOwnerId() && source.GetLocalId();
        const bool requireGeneration = Catalog->StaticTopicPath || Catalog->IndependentTopicMirror;
        TopicGenerationMismatch = requireGeneration && knownGeneration
            && (source.GetOwnerId() != expected.GetOwnerId() || source.GetLocalId() != expected.GetLocalId());
        const auto applied = config.GetReplicatedConfigVersion();
        if ((!requireGeneration || knownGeneration) && !TopicGenerationMismatch && applied >= Event.GetVersion()) {
            return Reply(NKikimrScheme::StatusSuccess);
        }
        YDB_LOG_DEBUG("Waiting for replicated topic configuration",
            {"path", DstPath},
            {"createTxId", Event.GetEntity().GetPath().GetCreateTxId()},
            {"expected", Event.GetVersion()},
            {"applied", applied});
        if (!Catalog->SourceProxy || !Catalog->StaticTopicPath) {
            return Reply(NKikimrScheme::StatusNotAvailable);
        }

        Schedule(TopicLookupTimeout, new TEvents::TEvWakeup());
        Become(&TThis::StateCheckStaticTopic);
        CheckTopicParent(Catalog->StaticTopicPath);
    }

    void CheckTopicParent(TString childPath) {
        const TString parent(ExtractParent(childPath));
        if (!parent || parent == childPath) {
            return Reply(NKikimrScheme::StatusNotAvailable);
        }
        TopicLookupPath = std::move(childPath);
        Send(Catalog->SourceProxy, new TEvYdbProxy::TEvListDirectoryRequest(parent,
            NYdb::NScheme::TListDirectorySettings().ClientTimeout(TopicLookupTimeout)), IEventHandle::FlagTrackDelivery);
    }

    STATEFN(StateCheckStaticTopic) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvListDirectoryResponse, Handle);
        case TEvents::TEvUndelivered::EventType:
        case TEvents::TEvWakeup::EventType:
            return Reply(NKikimrScheme::StatusNotAvailable);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvYdbProxy::TEvListDirectoryResponse::TPtr& ev) {
        using EType = NYdb::NScheme::ESchemeEntryType;
        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            if (EqualToOneOf(result.GetStatus(), NYdb::EStatus::SCHEME_ERROR, NYdb::EStatus::NOT_FOUND)) {
                return CheckTopicParent(TString(ExtractParent(TopicLookupPath)));
            }
            return Reply(NKikimrScheme::StatusNotAvailable);
        }
        for (const auto& entry : result.GetChildren()) {
            if (TStringBuf(entry.Name) != ExtractBase(TopicLookupPath)) {
                continue;
            }
            if (TopicLookupPath != Catalog->StaticTopicPath) {
                const bool directory = EqualToOneOf(entry.Type, EType::Directory, EType::SubDomain, EType::Unknown);
                return Reply(directory ? NKikimrScheme::StatusNotAvailable : NKikimrScheme::StatusSuccess);
            }
            if (entry.Type == EType::Unknown || !entry.CreatedAt.PlanStep || !entry.CreatedAt.TxId) {
                return Reply(NKikimrScheme::StatusNotAvailable);
            }
            if (!EqualToOneOf(entry.Type, EType::Topic, EType::PqGroup)
                || entry.CreatedAt.TxId != Event.GetEntity().GetPath().GetCreateTxId())
            {
                return Reply(NKikimrScheme::StatusSuccess);
            }
            if (TopicGenerationMismatch) {
                return Fail(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                    << "Static mirror has no matching source topic generation for " << Catalog->StaticTopicPath
                    << ", recreate the mirror");
            }
            return Reply(NKikimrScheme::StatusNotAvailable);
        }
        Reply(NKikimrScheme::StatusSuccess);
    }

    bool GuardDatabaseChange(NKikimrSchemeOp::TModifyScheme& tx, const TPathId& destination) const {
        const auto& source = Event.GetEntity().GetPath();
        const auto& config = AppData()->ReplicationConfig;
        if (!source.GetPathId().GetOwnerId() || !source.GetPathId().GetLocalId() || !destination
            || !SourceEndpoint || !DatabasePrincipal || !DatabaseUserToken)
        {
            return false;
        }
        if (OperationShard == destination.OwnerId) {
            auto& fence = *tx.AddApplyIf();
            fence.SetPathOwnerId(destination.OwnerId);
            fence.SetPathId(destination.LocalPathId);
        }
        auto& guard = NSchemeObjectEvents::SetDatabaseReplicationOwner(tx, {});
        destination.ToProto(guard.MutableDestinationId());
        SetDatabaseSource(guard);
        if (Event.GetProducerId() != MakeConsoleID() && NSchemeObjectEvents::FindExistingDatabaseMapping(config, guard, DstPath, destination)) {
            return true;
        }
        if (Event.GetProducerId() != MakeConsoleID() || ExtractBase(source.GetPath()) != ExtractBase(DstPath)) {
            return false;
        }
        for (const auto& mapping : config.GetDatabaseMappings()) {
            if (mapping.GetSourceEndpoint() == SourceEndpoint && mapping.GetSourceDirectory() == ExtractParent(source.GetPath())
                && mapping.GetDestinationDirectory() == ExtractParent(DstPath))
            {
                guard.SetReplicationOwner(DatabaseOwner(source.GetPathId()));
                return true;
            }
        }
        return false;
    }

    void Propose(const NKikimrSchemeOp::TPathDescription& dst, bool exists) {
        const auto dstType = dst.GetSelf().GetPathType();
        if (exists && (dstType == NKikimrSchemeOp::EPathTypeReplication || dstType == NKikimrSchemeOp::EPathTypeTransfer)
            && (Event.HasOwnerAltered() || Event.HasGrantsAltered() || Event.HasUserAttributesAltered()))
        {
            return Reply(NKikimrScheme::StatusSuccess);
        }
        if (Event.HasTopicAltered() && Catalog) {
            if (AppData()->FeatureFlags.GetEnableTopicSchemaReplication()) {
                return CheckTopicVersion(dst, exists);
            }
            if (Catalog->IndependentTopicMirror) {
                return Fail(NKikimrScheme::StatusPreconditionFailed,
                    "GLOBAL topic mirrors require EnableTopicSchemaReplication");
            }
        }
        auto operation = Handler.BuildOperation(Event, DstPath, dst);
        if (auto* classifier = std::get_if<NKikimrSchemeObjectEvents::TApplyClassifier>(&operation)) {
            if (!exists || !dst.HasDomainDescription() || !ReplicationPathId) {
                return Fail(NKikimrScheme::StatusPreconditionFailed, "Classifier requires a destination database and replication owner");
            }
            return ApplyClassifier(*classifier);
        }
        if (!std::holds_alternative<NKikimrSchemeOp::TModifyScheme>(operation)) {
            return ApplyResource(dst, operation);
        }
        const auto pathType = dst.GetSelf().GetPathType();
        const bool subdomain = pathType == NKikimrSchemeOp::EPathTypeSubDomain || pathType == NKikimrSchemeOp::EPathTypeExtSubDomain;
        if (IsDatabaseChange(Event)) {
            const auto& domain = dst.GetDomainDescription().GetDomainKey();
            if (!exists || !domain.GetSchemeShard() || !domain.GetPathId() || (!subdomain && domain.GetSchemeShard() == SchemeShardId)
                || domain.GetSchemeShard() != AppData()->DomainsInfo->GetDomain()->SchemeRoot)
            {
                return Fail(NKikimrScheme::StatusPreconditionFailed, "Expected an identified tenant database");
            }
            DestinationDatabaseId = TPathId(domain.GetSchemeShard(), domain.GetPathId());
            OperationShard = domain.GetSchemeShard();
            if (Event.HasDatabaseOwnerAltered() || Event.HasDatabaseGrantsAltered()) {
                if (SchemeShardId != domain.GetSchemeShard()) {
                    OperationShard = SchemeShardId;
                } else if (pathType == NKikimrSchemeOp::EPathTypeExtSubDomain) {
                    OperationShard = dst.GetDomainDescription().GetProcessingParams().GetSchemeShard();
                    if (!OperationShard) {
                        return Fail(NKikimrScheme::StatusNotAvailable, "Tenant SchemeShard is not configured");
                    }
                }
            }
        } else if (Event.HasOwnerAltered() || Event.HasGrantsAltered() || Event.HasUserAttributesAltered()) {
            if (subdomain) {
                return Fail(NKikimrScheme::StatusPreconditionFailed, "Database metadata requires an authenticated database event");
            }
            if (!exists) {
                return Fail(NKikimrScheme::StatusPathDoesNotExist, "Missing destination metadata path");
            }
        }
        auto ev = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(TxId, OperationShard);
        auto& tx = *ev->Record.AddTransaction();
        tx = std::move(std::get<NKikimrSchemeOp::TModifyScheme>(operation));
        if (IsDatabaseChange(Event)) {
            if (!GuardDatabaseChange(tx, DestinationDatabaseId)) {
                return Fail(NKikimrScheme::StatusPreconditionFailed, "Database mapping or generation does not match");
            }
            ev->Record.SetOwner(DatabasePrincipal);
            ev->Record.SetUserToken(DatabaseUserToken);
        } else {
            tx.SetInternal(true);
            auto& eventId = *ev->Record.MutableSchemeObjectEvent();
            ReplicationPathId.ToProto(eventId.MutableReplicationPathId());
            eventId.SetTargetId(TargetId);
            eventId.SetProducerId(Event.GetProducerId());
            eventId.SetSeqNo(Event.GetSeqNo());
            eventId.SetFingerprint(Fingerprint);
        }
        OperationType = tx.GetOperationType();
        if (OperationType == NKikimrSchemeOp::ESchemeOpCreateCdcStream
            || OperationType == NKikimrSchemeOp::ESchemeOpAlterCdcStream
            || OperationType == NKikimrSchemeOp::ESchemeOpDropCdcStream)
        {
            ReplicationPathId.ToProto(tx.MutableExpectedReplicationOwnerPathId());
        }
        if (!GuardCatalogPath(tx, dst)) {
            return Fail(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                << "Refusing to modify an unowned catalog path " << DstPath);
        }
        LookupOnly = false;
        if (ObservedPathId && (!exists || dst.GetSelf().GetPathId() != ObservedPathId
            || dst.GetSelf().GetSchemeshardId() != SchemeShardId))
        {
            return Fail(NKikimrScheme::StatusPreconditionFailed, "Observed destination path was replaced");
        }
        ChangedPathId.reset();
        if (OperationType == NKikimrSchemeOp::ESchemeOpCreateColumnTable) {
            ReplicationPathId.ToProto(tx.MutableExpectedReplicationOwnerPathId());
            if (tx.GetCreateColumnTable().HasSchemaPresetName()) {
                if (!ExpectedPathId) {
                    return Fail(NKikimrScheme::StatusPreconditionFailed, "Unowned destination column store");
                }
                TPathId(SchemeShardId, ExpectedPathId).ToProto(tx.MutableCreateColumnTable()->MutableColumnStorePathId());
                tx.AddApplyIf()->SetPathId(ExpectedPathId);
            }
        }
        if (IsIndexEvent(Event) && !PrepareIndexOperation(dst, tx)) {
            return;
        }
        switch (OperationType) {
        case NKikimrSchemeOp::ESchemeOpAlterLogin:
            ReplicationPathId.ToProto(tx.MutableExpectedReplicationOwnerPathId());
            break;
        case NKikimrSchemeOp::ESchemeOpCreateTransfer:
            if (!exists || !ExpectedPathId || dst.GetSelf().GetPathId() != ExpectedPathId
                || dst.GetSelf().GetSchemeshardId() != SchemeShardId)
            {
                return Fail(NKikimrScheme::StatusPreconditionFailed, "Unowned transfer output table");
            }
            tx.AddApplyIf()->SetPathId(ExpectedPathId);
            [[fallthrough]];
        case NKikimrSchemeOp::ESchemeOpMkDir:
        case NKikimrSchemeOp::ESchemeOpCreateReplication:
        case NKikimrSchemeOp::ESchemeOpCreateCdcStream:
        case NKikimrSchemeOp::ESchemeOpCreateColumnTable:
        case NKikimrSchemeOp::ESchemeOpCreateColumnStore:
        case NKikimrSchemeOp::ESchemeOpCreateTable:
        case NKikimrSchemeOp::ESchemeOpCreatePersQueueGroup:
        case NKikimrSchemeOp::ESchemeOpCreateView:
        case NKikimrSchemeOp::ESchemeOpCreateSequence:
        case NKikimrSchemeOp::ESchemeOpCreateSecret:
        case NKikimrSchemeOp::ESchemeOpCreateStreamingQuery:
        case NKikimrSchemeOp::ESchemeOpCreateBlockStoreVolume:
        case NKikimrSchemeOp::ESchemeOpCreateFileStore:
        case NKikimrSchemeOp::ESchemeOpCreateSolomonVolume:
        case NKikimrSchemeOp::ESchemeOpCreateBlobDepot:
        case NKikimrSchemeOp::ESchemeOpCreateRtmrVolume:
        case NKikimrSchemeOp::ESchemeOpCreateTestShardSet:
        case NKikimrSchemeOp::ESchemeOpCreateKesus:
        case NKikimrSchemeOp::ESchemeOpCreateBackupCollection:
        case NKikimrSchemeOp::ESchemeOpCreateResourcePool:
        case NKikimrSchemeOp::ESchemeOpCreateSysView:
        case NKikimrSchemeOp::ESchemeOpCreateExternalDataSource:
        case NKikimrSchemeOp::ESchemeOpCreateExternalTable:
            if (tx.GetReplaceIfExists()) {
                if (!exists || !ExpectedPathId || dst.GetSelf().GetPathId() != ExpectedPathId
                    || dst.GetSelf().GetSchemeshardId() != SchemeShardId)
                {
                    return Fail(NKikimrScheme::StatusPreconditionFailed, "Refusing to replace an unowned destination path");
                }
                tx.AddApplyIf()->SetPathId(ExpectedPathId);
                break;
            }
            tx.SetFailOnExist(true);
            CreatingPath = true;
            if (OperationType == NKikimrSchemeOp::ESchemeOpMkDir && exists) {
                if (!dst.GetSelf().GetCreateFinished() || dst.GetSelf().GetPathState() == NKikimrSchemeOp::EPathStateDrop) {
                    return Retry();
                }
                const auto type = dst.GetSelf().GetPathType();
                if (type != NKikimrSchemeOp::EPathTypeDir
                    && !(DirectoryRoot && (type == NKikimrSchemeOp::EPathTypeSubDomain
                        || type == NKikimrSchemeOp::EPathTypeExtSubDomain)))
                {
                    return Fail(NKikimrScheme::StatusPreconditionFailed, "Expected a destination directory");
                }
                LookupOnly = true;
                ObservedPathId = dst.GetSelf().GetPathId();
                ChangedPathId = ObservedPathId;
            }
            break;
        case NKikimrSchemeOp::ESchemeOpModifyACL:
        case NKikimrSchemeOp::ESchemeOpAlterUserAttributes:
            if (IsDatabaseChange(Event)) {
                break;
            }
            if (!exists) {
                return Fail(NKikimrScheme::StatusPathDoesNotExist, DstPath);
            }
            if (!Catalog || !Catalog->PathId) {
                const auto& path = dst.GetSelf();
                const bool mappedRoot = DirectoryRoot && (path.GetPathType() == NKikimrSchemeOp::EPathTypeDir
                    || path.GetPathType() == NKikimrSchemeOp::EPathTypeSubDomain
                    || path.GetPathType() == NKikimrSchemeOp::EPathTypeExtSubDomain);
                if (!path.GetPathId() || path.GetSchemeshardId() != SchemeShardId
                    || (ExpectedPathId ? path.GetPathId() != ExpectedPathId : !mappedRoot))
                {
                    return Fail(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                        << "Refusing to modify metadata of an unowned destination path " << DstPath);
                }
                if (!ExpectedPathId) {
                    ObservedPathId = path.GetPathId();
                    ChangedPathId = ObservedPathId;
                }
                auto& fence = *tx.AddApplyIf();
                fence.SetPathId(path.GetPathId());
                fence.SetPathOwnerId(path.GetSchemeshardId());
                fence.SetPathVersion(path.GetPathVersion());
            }
            break;
        case NKikimrSchemeOp::ESchemeOpDropTransfer:
        case NKikimrSchemeOp::ESchemeOpDropReplication:
        case NKikimrSchemeOp::ESchemeOpDropCdcStream:
        case NKikimrSchemeOp::ESchemeOpRmDir:
        case NKikimrSchemeOp::ESchemeOpDropColumnTable:
        case NKikimrSchemeOp::ESchemeOpDropColumnStore:
        case NKikimrSchemeOp::ESchemeOpDropTable:
        case NKikimrSchemeOp::ESchemeOpDropPersQueueGroup:
        case NKikimrSchemeOp::ESchemeOpDropView:
        case NKikimrSchemeOp::ESchemeOpDropSequence:
        case NKikimrSchemeOp::ESchemeOpDropSecret:
        case NKikimrSchemeOp::ESchemeOpDropExternalDataSource:
        case NKikimrSchemeOp::ESchemeOpDropExternalTable:
        case NKikimrSchemeOp::ESchemeOpDropStreamingQuery:
        case NKikimrSchemeOp::ESchemeOpDropBlockStoreVolume:
        case NKikimrSchemeOp::ESchemeOpDropFileStore:
        case NKikimrSchemeOp::ESchemeOpDropSolomonVolume:
        case NKikimrSchemeOp::ESchemeOpDropTestShardSet:
        case NKikimrSchemeOp::ESchemeOpDropKesus:
        case NKikimrSchemeOp::ESchemeOpDropBackupCollection:
        case NKikimrSchemeOp::ESchemeOpDropResourcePool:
        case NKikimrSchemeOp::ESchemeOpDropSysView:
            ChangedPathId = 0;
            if (!exists) {
                LookupOnly = true;
                break;
            }
            [[fallthrough]];
        case NKikimrSchemeOp::ESchemeOpAlterColumnTable:
        case NKikimrSchemeOp::ESchemeOpAlterColumnStore:
        case NKikimrSchemeOp::ESchemeOpAlterBlockStoreVolume:
        case NKikimrSchemeOp::ESchemeOpAlterFileStore:
        case NKikimrSchemeOp::ESchemeOpAlterSolomonVolume:
        case NKikimrSchemeOp::ESchemeOpAssignBlockStoreVolume:
        case NKikimrSchemeOp::ESchemeOpAlterTransfer:
        case NKikimrSchemeOp::ESchemeOpAlterReplication:
        case NKikimrSchemeOp::ESchemeOpAlterCdcStream:
        case NKikimrSchemeOp::ESchemeOpAlterSequence:
        case NKikimrSchemeOp::ESchemeOpAlterKesus:
        case NKikimrSchemeOp::ESchemeOpAlterResourcePool:
        case NKikimrSchemeOp::ESchemeOpAlterSecret:
        case NKikimrSchemeOp::ESchemeOpAlterStreamingQuery:
            if (!ExpectedPathId || dst.GetSelf().GetPathId() != ExpectedPathId
                || dst.GetSelf().GetSchemeshardId() != SchemeShardId)
            {
                return Fail(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                    << "Refusing to modify an unowned destination path " << ObjectPath());
            }
            tx.AddApplyIf()->SetPathId(ExpectedPathId);
            break;
        default:
            break;
        }

        if (CreatingPath || ChangedPathId.has_value() || tx.GetReplaceIfExists() || ExpectedPathId
            || OperationType == NKikimrSchemeOp::ESchemeOpAlterColumnTable
            || OperationType == NKikimrSchemeOp::ESchemeOpAlterColumnStore
            || Event.HasBlockStoreVolumeAltered() || Event.HasBlockStoreVolumeAssigned()
            || Event.HasFileStoreAltered() || Event.HasSolomonVolumeAltered()
            || OperationType == NKikimrSchemeOp::ESchemeOpAlterCdcStream)
        {
            const auto& id = Event.GetEntity().GetPath().GetPathId();
            if (!Event.GetProducerId() || !id.GetLocalId() || id.GetOwnerId() != Event.GetProducerId()) {
                return Fail(NKikimrScheme::StatusPreconditionFailed, "Invalid source object identity");
            }
        }
        if (Event.HasFileStoreAltered()
            && Event.GetFileStoreAltered().GetConfig().GetBlockSize() != dst.GetFileStoreDescription().GetConfig().GetBlockSize())
        {
            return Fail(NKikimrScheme::StatusPreconditionFailed, "FileStore block size does not match the destination");
        }
        if (Event.HasBlockStoreVolumeAssigned()) {
            const auto& volume = dst.GetBlockStoreVolumeDescription();
            const auto version = Event.GetBlockStoreVolumeAssigned().GetTokenVersion();
            if (!volume.HasTokenVersion() || !volume.GetMountToken().empty()) {
                return Fail(NKikimrScheme::StatusPreconditionFailed, "Cannot change a local BlockStore assignment through replication");
            }
            if (volume.GetTokenVersion() != version && volume.GetTokenVersion() != version - 1) {
                return Fail(NKikimrScheme::StatusPreconditionFailed, "BlockStore mount token version mismatch");
            }
        }
        if (LookupOnly) {
            ev->Record.MutableSchemeObjectEvent()->SetLookupOnly(true);
            tx.AddApplyIf()->SetPathId(0);
        }
        if ((Event.HasDatabaseSettingsChanged() || Event.HasDatabaseUserAttributesAltered())
            && SchemeShardId == DestinationDatabaseId.OwnerId && pathType == NKikimrSchemeOp::EPathTypeExtSubDomain)
        {
            const auto tenant = dst.GetDomainDescription().GetProcessingParams().GetSchemeShard();
            if (!tenant) {
                return Fail(NKikimrScheme::StatusNotAvailable, "Tenant SchemeShard is not configured");
            }
            auto request = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(DstPath);
            *request->Record.MutableExpectedDatabaseMapping() = *NSchemeObjectEvents::GetDatabaseReplicationGuard(tx);
            PendingDatabaseChange = std::move(ev);
            OperationShard = tenant;
            Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), OperationShard, true));
            Become(&TThis::StateVerifyTenant);
            return;
        }
        SendOperation(std::move(ev));
    }

    STATEFN(StateVerifyTenant) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, VerifyTenant);
        default:
            return StateBase(ev);
        }
    }

    void VerifyTenant(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto& record = ev->Get()->GetRecord();
        if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
            return Fail(record.GetStatus(), record.GetReason());
        }
        if (!record.GetDatabaseReplicationOwnerConfirmed()) {
            return Fail(NKikimrScheme::StatusPreconditionFailed, "Database replication owner or generation changed");
        }
        Send(PipeCache, new TEvPipeCache::TEvUnlink(OperationShard));
        OperationShard = SchemeShardId;
        SendOperation(std::move(PendingDatabaseChange));
    }

    void SendOperation(THolder<TEvSchemeShard::TEvModifySchemeTransaction> ev) {
        Send(PipeCache, new TEvPipeCache::TEvForward(ev.Release(), OperationShard, true));
        Schedule(ReplyTimeout, new TEvents::TEvWakeup(++ReplyTimer));
        Become(&TThis::StateExecute);
    }

    STATEFN(StateExecute) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateExecute"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
            hFunc(TEvSchemeShard::TEvNotifyTxCompletionResult, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag == ReplyTimer) {
            Resume();
        }
    }

    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        if (record.GetTxId() != TxId || Accepted) {
            return;
        }

        if (LookupOnly && !record.HasOriginalTxId()) {
            if (record.GetStatus() == NKikimrScheme::StatusTxIdNotExists) {
                if (CreatingPath && !DirectoryRoot) {
                    return Fail(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                        << "Refusing to adopt an unowned destination directory " << DstPath);
                }
                return Reply(NKikimrScheme::StatusSuccess);
            }
            if (CreatingPath && record.GetStatus() == NKikimrScheme::StatusSuccess && !record.HasPathId()) {
                return Reply(NKikimrScheme::StatusSuccess);
            }
        }
        if (Event.HasBlockStoreVolumeDropped() && record.GetStatus() == NKikimrScheme::StatusSuccess) {
            return Fail(NKikimrScheme::StatusPreconditionFailed, "Destination BlockStore volume rejected the fill generation condition");
        }
        if (record.GetStatus() != NKikimrScheme::StatusAccepted && record.GetStatus() != NKikimrScheme::StatusSuccess) {
            if (OperationType == NKikimrSchemeOp::ESchemeOpMkDir && !LookupOnly && record.GetPathCreateTxId()
                && (record.GetStatus() == NKikimrScheme::StatusSchemeError || record.GetStatus() == NKikimrScheme::StatusAlreadyExists))
            {
                return Retry();
            }
            return Fail(record.GetStatus(), record.GetReason());
        }
        if (!record.GetReason().empty()) {
            return Fail(NKikimrScheme::StatusPreconditionFailed, record.GetReason());
        }
        if (CreatingPath && (!Event.GetColumnTableCreated().GetSchema().IndexesSize()
            || record.GetStatus() == NKikimrScheme::StatusSuccess))
        {
            if (!record.GetPathId()) {
                return Fail(NKikimrScheme::StatusPreconditionFailed, "Create did not return a path id");
            }
            ChangedPathId = record.GetPathId();
            ObservedPathId = 0;
        }
        if (record.GetStatus() == NKikimrScheme::StatusAccepted) {
            if (record.HasOriginalTxId()) {
                TxId = record.GetOriginalTxId();
            }
            Accepted = true;
            return AwaitCompletion();
        }

        CompleteSchemeChange();
    }

    void AwaitCompletion() {
        Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvNotifyTxCompletion(TxId), OperationShard, true));
        Schedule(ReplyTimeout, new TEvents::TEvWakeup(++ReplyTimer));
        Become(&TThis::StateExecute);
    }

    void Resume() {
        if (Accepted) {
            return AwaitCompletion();
        }
        AllocateTxId();
    }

    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev) {
        if (Accepted && ev->Get()->Record.GetTxId() == TxId) {
            if (CreatingPath && !ChangedPathId) {
                return DescribeDst();
            }
            CompleteSchemeChange();
        }
    }

    void CompleteSchemeChange() {
        if (!Event.HasDatabaseUserAttributesAltered()) {
            return Reply(NKikimrScheme::StatusSuccess);
        }
        Accepted = false;
        auto request = MakeHolder<TEvConsole::TEvReplicateDatabaseRequest>();
        request->Record.SetUserToken(DatabaseUserToken);
        if (Event.GetProducerId() == MakeConsoleID()) {
            request->Record.SetReplicationOwner(DatabaseOwner(Event.GetEntity().GetPath().GetPathId()));
        }
        auto& sync = *request->Record.MutableSyncAttributes();
        sync.SetDatabase(DstPath);
        DestinationDatabaseId.ToProto(sync.MutableDestinationId());
        SendDatabaseRequest(std::move(request));
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        if (ev->Get()->TabletId == SchemeShardId || ev->Get()->TabletId == OperationShard) {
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

    void Fail(NKikimrScheme::EStatus status, const TString& reason) {
        if (Event.GetProducerId() == MakeConsoleID() && IsDatabaseChange(Event)
            && status == NKikimrScheme::StatusPreconditionFailed && reason.Contains("Database replication owner or generation changed")
            && ApplyIfRetries < MaxMissingPathRetries)
        {
            ++ApplyIfRetries;
            return Retry();
        }
        if ((Catalog || IsPathMetadata(Event)) && status == NKikimrScheme::StatusPreconditionFailed
            && reason.Contains("ApplyIf") && ApplyIfRetries < MaxMissingPathRetries)
        {
            ++ApplyIfRetries;
            return Retry();
        }
        if (status == NKikimrScheme::StatusPathDoesNotExist
            && IsPathMetadata(Event)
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
        Schedule(RetryInterval, new TEvents::TEvWakeup(++ReplyTimer));
        Become(&TThis::StateRetry);
    }

    STATEFN(StateRetry) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvents::TEvWakeup, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void Reply(NKikimrScheme::EStatus status, const TString& error = {}) {
        auto reply = MakeHolder<TEvPrivate::TEvSchemeObjectEventApplied>(ReplicationId, TargetId, status, error);
        reply->ChangedPathId = ChangedPathId;
        reply->ObservedDirectory = ObservedPathId != 0;
        Send(Parent, reply.Release());
        PassAway();
    }

    void PassAway() override {
        if (PipeCache) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(SchemeShardId));
            if (OperationShard != SchemeShardId) {
                Send(PipeCache, new TEvPipeCache::TEvUnlink(OperationShard));
            }
        }
        TActorBootstrapped<TSchemeObjectEventApplier>::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_ALTERER;
    }

    explicit TSchemeObjectEventApplier(const TActorId& parent, ui64 schemeShardId, ui64 rid, ui64 tid,
            NKikimrSchemeObjectEvents::TEvent&& event, const TDecision& decision,
            ui64 expectedPathId, const TPathId& replicationPathId, ui64 expectedNodeId,
            const TSchemeObjectEventDispatcher::TWorkerSession& session, ui64 fingerprint, bool directoryRoot,
            const TString& sourceEndpoint)
        : Parent(parent)
        , SchemeShardId(schemeShardId)
        , ReplicationId(rid)
        , TargetId(tid)
        , Event(std::move(event))
        , DstPath(decision.DstPath)
        , Handler(*decision.Handler)
        , Catalog(decision.Catalog)
        , ExpectedPathId(expectedPathId)
        , ReplicationPathId(replicationPathId)
        , ExpectedNodeId(expectedNodeId)
        , Session(session)
        , Fingerprint(fingerprint)
        , DirectoryRoot(directoryRoot)
        , SourceEndpoint(sourceEndpoint)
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
    ui64 OperationShard = SchemeShardId;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const NKikimrSchemeObjectEvents::TEvent Event;
    const TString DstPath;
    const ISchemeObjectEventHandler& Handler;
    const std::optional<TCatalogGuard> Catalog;
    const ui64 ExpectedPathId;
    const TPathId ReplicationPathId;
    const ui64 ExpectedNodeId;
    const TSchemeObjectEventDispatcher::TWorkerSession Session;
    static constexpr auto TopicLookupTimeout = TDuration::Seconds(5);
    TString TopicLookupPath;
    bool TopicGenerationMismatch = false;
    const ui64 Fingerprint;
    const bool DirectoryRoot;
    bool LookupOnly = false;
    ui64 ObservedPathId = 0;
    const TString SourceEndpoint;
    TString DatabasePrincipal;
    TPathId DestinationDatabaseId;
    THolder<TEvSchemeShard::TEvModifySchemeTransaction> PendingDatabaseChange;
    TString DatabaseUserToken;
    TString DatabaseOperationId;
    bool CreatingPath = false;
    bool Accepted = false;
    std::optional<ui64> ChangedPathId;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    ui64 TxId = 0;
    ui64 ReplyTimer = 0;
    TActorId PipeCache;
    NKikimrSchemeOp::EOperationType OperationType = NKikimrSchemeOp::ESchemeOpModifyACL;
    ui32 MissingPathRetries = 0;
    ui32 ApplyIfRetries = 0;
    static constexpr ui32 MaxMissingPathRetries = 15;
    static constexpr auto RetryInterval = TDuration::Seconds(1);
    static constexpr auto ReplyTimeout = TDuration::Seconds(10);

}; // TSchemeObjectEventApplier

TString ToSourcePath(const TString& path, const TString& database) {
    return CanonizePath(IsStartWithSlash(path) ? path : database + "/" + path);
}

bool HasInternalName(const TString& path) {
    return AnyOf(SplitPath(path), [](const auto& name) {
        return NNaming::IsInternalName(name);
    });
}

std::optional<TString> MapByRoot(const TReplication& replication, const TString& database, const TString& path) {
    if (replication.GetConfig().GetNestedTableOnly()) {
        return std::nullopt;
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

std::optional<TString> MapToDst(const TReplication& replication, const NKikimrSchemeObjectEvents::TEvent& event) {
    const auto database = GetEventsSourceDatabase(replication.GetConfig(), replication.GetDatabase());
    const auto path = ToSourcePath(event.GetEntity().GetPath().GetPath(), database);
    if (HasInternalName(path)) {
        return std::nullopt;
    }

    // The database-wide reader of a nested task exists only to pair the
    // table's CDC markers with their schema payloads. A name match alone
    // cannot authorize an ACL, a replacement object or an index impl table.
    const auto& config = replication.GetConfig();
    if (config.GetNestedTableOnly()) {
        const auto& source = event.GetEntity().GetPath();
        if (source.GetPathType() != NKikimrSchemeOp::EPathTypeTable || source.GetPath() != path
            || !event.GetVersion() || !GetTableBarrierTxId(event).value_or(0)
            || config.GetSpecific().TargetsSize() != 1)
        {
            return std::nullopt;
        }
        const auto& root = config.GetSpecific().GetTargets(0);
        if (ToSourcePath(root.GetSrcPath(), database) != path) {
            return std::nullopt;
        }
        for (const auto* target : replication.GetTargets()) {
            if (target->GetKind() == TReplication::ETargetKind::Table
                && ToSourcePath(target->GetSrcPath(), database) == path && target->GetDstPath() == root.GetDstPath())
            {
                // A user feed published before our stream was created (or
                // after it was retired) has no paired CDC record. Never use
                // bootstrap or direct ROW DDL by name for such a feed.
                const auto subscribed = [&](const auto& change) {
                    return target->GetStreamName() && target->GetStreamSchemaChanges().value_or(true)
                        && IsIn(change.GetSubscribers().GetStreamNames(), target->GetStreamName());
                };
                if ((event.HasChangefeedCreated() && !subscribed(event.GetChangefeedCreated()))
                    || (event.HasChangefeedAltered() && !subscribed(event.GetChangefeedAltered()))
                    || (event.HasChangefeedDropped() && !subscribed(event.GetChangefeedDropped())))
                {
                    return std::nullopt;
                }
                return target->GetDstPath();
            }
        }
        return std::nullopt;
    }

    for (const auto* target : replication.GetTargets()) {
        if (target->GetKind() != TReplication::ETargetKind::SchemeObjectEvents
            && ToSourcePath(target->GetSrcPath(), database) == path)
        {
            if (target->GetKind() == TReplication::ETargetKind::Table && !IsSchemaSync(replication.GetConfig())
                && (event.HasTableCreated() || event.HasTableDropped()))
            {
                return std::nullopt;
            }
            if (target->GetKind() == TReplication::ETargetKind::Topic
                && !replication.GetConfig().GetSchemaSync().GetFollowTopics()
                && (event.HasTopicCreated() || event.HasTopicDropped()))
            {
                return std::nullopt;
            }
            return target->GetDstPath();
        }
    }

    return MapByRoot(replication, database, path);
}

bool RemapColumnTableTiers(const TReplication& replication, NKikimrSchemeOp::TColumnDataLifeCycle& ttl) {
    if (!ttl.HasEnabled()) {
        return true;
    }
    const auto database = GetEventsSourceDatabase(replication.GetConfig(), replication.GetDatabase());
    for (auto& tier : *ttl.MutableEnabled()->MutableTiers()) {
        if (!tier.HasEvictToExternalStorage()) {
            continue;
        }
        auto& eviction = *tier.MutableEvictToExternalStorage();
        const auto source = ToSourcePath(eviction.GetStorage(), database);
        if (!eviction.GetStorage() || HasInternalName(source)
            || AnyOf(SplitPath(source), [](const auto& part) { return part == "." || part == ".."; }))
        {
            return false;
        }
        const auto dst = MapByRoot(replication, database, source);
        if (!dst) {
            return false;
        }
        eviction.SetStorage(*dst);
    }
    return true;
}

TDecision RouteCatalogEvent(TReplication& replication, const NKikimrSchemeObjectEvents::TEvent& event,
        TDecision decision)
{
    using EKind = TReplication::ETargetKind;
    const auto& path = event.GetEntity().GetPath();
    const bool metadata = IsPathMetadata(event);
    const bool table = event.HasTableCreated() || event.HasTableDropped() || event.HasTableAltered()
        || event.HasColumnConstraintsChanged() || event.HasTableTruncated() || event.HasPrimaryKeyExtended()
        || event.HasStatisticsCreated() || event.HasStatisticsDropped() || event.HasChangefeedCreated()
        || event.HasChangefeedAltered() || event.HasChangefeedDropped()
        || (metadata && path.GetPathType() == NKikimrSchemeOp::EPathTypeTable);
    const bool topic = event.HasTopicCreated() || event.HasTopicDropped() || event.HasTopicAltered()
        || (metadata && path.GetPathType() == NKikimrSchemeOp::EPathTypePersQueueGroup);
    if (!table && !topic) {
        if (metadata) {
            decision.Catalog.emplace();
        }
        return decision;
    }
    if (topic && !replication.GetConfig().GetSchemaSync().GetFollowTopics()) {
        return decision;
    }

    auto& state = replication.GetSchemaSync();
    const auto database = GetEventsSourceDatabase(replication.GetConfig(), replication.GetDatabase());
    const auto srcPath = ToSourcePath(path.GetPath(), database);
    const auto identity = ToString(path.GetCreateTxId());
    const auto* object = state.FindBySrcPath(srcPath);
    if (!path.GetCreateTxId() || !path.GetPathId().GetLocalId() || !event.GetProducerId()
        || path.GetPathId().GetOwnerId() != event.GetProducerId())
    {
        return {.Action = EAction::Fail, .Error = TStringBuilder() << "Missing source identity for " << srcPath};
    }

    const auto kind = topic ? EKind::Topic : EKind::Table;
    auto probe = std::exchange(state.EventProbe, std::nullopt);
    const bool sameProbe = probe && probe->SrcPath == srcPath && probe->SrcIdentity == identity && probe->Kind == kind;
    const bool dropping = event.HasTableDropped() || event.HasTopicDropped();
    if (!object || object->SrcIdentity != identity || object->Kind != kind) {
        if (sameProbe) {
            if (probe->Unsupported && !probe->Gone) {
                return {.Action = EAction::Fail, .Error = TStringBuilder() << "Catalog cannot follow " << srcPath};
            }
            if (probe->Gone) {
                decision.Action = EAction::Skip;
                if (dropping) {
                    decision.ChangedPathId = 0;
                } else if (topic) {
                    state.EventProbe = std::move(probe);
                }
                return decision;
            }
        }
    } else if (!dropping && object->State == ESchemaObjectState::Active && !object->MissingCount) {
        const auto* target = replication.FindTarget(object->TargetId);
        if (target && target->GetDstState() == TReplication::EDstState::Ready && target->GetDstPathId()
            && target->GetStreamState() == TReplication::EStreamState::Ready
            && target->GetKind() == kind && target->GetDstPath() == decision.DstPath
            && target->GetDstPathId().OwnerId == replication.GetSchemeShardId())
        {
            if (event.HasTableCreated() || event.HasTopicCreated()) {
                decision.Action = EAction::Skip;
                decision.ChangedPathId = target->GetDstPathId().LocalPathId;
            } else if (event.HasTableAltered() && !target->GetStreamSchemaChanges().has_value()) {
                decision.Action = EAction::Wait;
            } else if (event.HasTableAltered() && !event.GetTableAltered().HasSettings()
                && target->GetStreamSchemaChanges().value_or(false))
            {
                decision.Action = EAction::Skip;
            } else {
                decision.Catalog.emplace();
                decision.Catalog->PathId = target->GetDstPathId();
                decision.Catalog->ColumnsFollowStream = target->GetStreamSchemaChanges().value_or(false);
                if (kind == EKind::Topic) {
                    decision.Catalog->MirrorConsumer = target->GetStreamConsumerName();
                    decision.Catalog->IndependentTopicMirror = replication.HasGlobalCatalog();
                }
            }
            return decision;
        }
    }

    if (sameProbe) {
        state.EventProbe = std::move(probe);
    } else {
        state.EventProbe = TSchemaSyncState::TEventProbe{srcPath, identity, kind};
    }
    return {.Action = EAction::RefreshCatalog, .DstPath = std::move(decision.DstPath)};
}

} // anonymous namespace

bool TSchemeObjectEventDispatcher::Load(NIceDb::TNiceDb& db, const THashMap<ui64, TReplication::TPtr>& replications) {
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

    auto paths = db.Table<TPathsTable>().Select();
    if (!paths.IsReady()) {
        return false;
    }
    while (!paths.EndOfSet()) {
        const auto key = std::make_tuple(paths.GetValue<TPathsTable::ReplicationId>(), paths.GetValue<TPathsTable::TargetId>(),
            paths.GetValue<TPathsTable::ProducerId>(), paths.GetValue<TPathsTable::SrcPathId>());
        PathBindings[key] = {
            .Owned = paths.GetValue<TPathsTable::DstPathId>(),
            .ObservedDirectory = paths.GetValueOrDefault<TPathsTable::ObservedDirectoryId>(0),
        };
        if (paths.HaveValue<TPathsTable::ColumnCreateTxId>()) {
            const auto& [rid, tid, producer, srcId] = key;
            const auto* replication = replications.FindPtr(rid);
            auto* target = replication ? dynamic_cast<TTargetSchemeObjectEvents*>((*replication)->FindTarget(tid)) : nullptr;
            if (target) {
                target->SetColumnReplica({
                    .Source = TPathId(producer, srcId),
                    .CreateTxId = paths.GetValue<TPathsTable::ColumnCreateTxId>(),
                    .SrcPath = paths.GetValue<TPathsTable::ColumnSrcPath>(),
                    .DstPath = paths.GetValue<TPathsTable::ColumnDstPath>(),
                    .DstPathId = paths.GetValue<TPathsTable::DstPathId>(),
                }, paths.GetValueOrDefault<TPathsTable::ColumnSessionId>());
            }
        }
        if (!paths.Next()) {
            return false;
        }
    }
    return true;
}

void TSchemeObjectEventDispatcher::Clear() {
    PathBindings.clear();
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
        TReplication& replication, ui64 targetId, NKikimrSchemeObjectEvents::TEvent& event) const
{
    const auto rid = replication.GetId();
    if (event.HasColumnConstraintsChanged() && (!event.GetProducerId() || !event.GetSeqNo())) {
        return {.Action = EAction::Fail, .Error = "Column constraints event requires a producer and sequence number"};
    }
    const auto* last = LastSeqNo.FindPtr(std::make_tuple(rid, targetId, event.GetProducerId()));
    if (last && event.GetSeqNo() <= *last) {
        return {.Action = EAction::Acknowledge};
    }

    if (InFlight.contains(std::make_pair(rid, targetId))) {
        return {.Action = EAction::Wait};
    }

    const auto* handler = FindSchemeObjectEventHandler(event.GetChangeCase());
    if (!handler && !event.HasColumnConstraintsChanged() && !event.HasPrimaryKeyExtended()) {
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

    const auto sourceType = event.GetEntity().GetPath().GetPathType();
    if ((sourceType == NKikimrSchemeOp::EPathTypeReplication || sourceType == NKikimrSchemeOp::EPathTypeTransfer)
        && (event.HasOwnerAltered() || event.HasGrantsAltered() || event.HasUserAttributesAltered()))
    {
        return {.Action = EAction::Skip};
    }

    if ((event.HasGrantsAltered() && !event.GetGrantsAltered().HasAcl())
        || (event.HasDatabaseGrantsAltered() && !event.GetDatabaseGrantsAltered().HasAcl()))
    {
        return {.Action = EAction::Fail, .Error = TStringBuilder() << "GrantsAltered has no ACL snapshot for " << *dstPath};
    }
    if (event.HasPrimaryKeyExtended()) {
        const auto& change = event.GetPrimaryKeyExtended();
        if (!event.GetProducerId() || !event.GetSeqNo() || !event.GetVersion() || !change.GetBarrierTxId()
            || !change.GetPreviousPrimaryKeySize() || change.GetPreviousPrimaryKeySize() >= change.KeyColumnNamesSize())
        {
            return {.Action = EAction::Fail, .Error = "Primary key extension requires a table CDC barrier and an existing key prefix"};
        }
    }
    if (event.HasColumnConstraintsChanged()) {
        auto& change = *event.MutableColumnConstraintsChanged();
        if (!event.GetVersion() || !change.GetBarrierTxId() || !change.ColumnsSize()) {
            return {.Action = EAction::Fail, .Error = "Column constraints require a table CDC barrier"};
        }
        const auto database = GetEventsSourceDatabase(replication.GetConfig(), replication.GetDatabase());
        for (auto& column : *change.MutableColumns()) {
            if (!column.HasDefaultFromSequence()) {
                continue;
            }
            const auto& sequence = column.GetDefaultFromSequence();
            if (!sequence || HasInternalName(sequence)
                || AnyOf(SplitPath(sequence), [](const auto& part) { return part == "." || part == ".."; }))
            {
                return {.Action = EAction::Fail, .Error = "Invalid column default sequence path"};
            }
            if (IsStartWithSlash(sequence)) {
                const auto dst = MapByRoot(replication, database, CanonizePath(sequence));
                if (!dst) {
                    return {.Action = EAction::Fail, .Error = "Column default sequence is outside the replication mapping"};
                }
                column.SetDefaultFromSequence(*dst);
            } else if (sequence.Contains('/')) {
                return {.Action = EAction::Fail, .Error = "Expected a table-local sequence name"};
            }
        }
    }

    if ((event.GetColumnTableCreated().HasTtlSettings()
            && !RemapColumnTableTiers(replication, *event.MutableColumnTableCreated()->MutableTtlSettings()))
        || (event.GetColumnTableAltered().HasAlterTtlSettings()
            && !RemapColumnTableTiers(replication, *event.MutableColumnTableAltered()->MutableAlterTtlSettings())))
    {
        return {.Action = EAction::Fail, .Error = "Column table tier is outside the replication mapping"};
    }

    if (event.HasBlockStoreVolumeCreated() || event.HasBlockStoreVolumeAltered()) {
        const auto& config = event.HasBlockStoreVolumeCreated()
            ? event.GetBlockStoreVolumeCreated().GetConfig()
            : event.GetBlockStoreVolumeAltered().GetConfig();
        if (!config.HasBlockSize() || !config.PartitionsSize() || !NSchemeObjectEvents::IsPortableBlockStoreConfig(config)) {
            return {.Action = EAction::Fail, .Error = "Unsupported BlockStore volume configuration"};
        }
    }
    if (event.HasBlockStoreVolumeDropped() && !event.GetBlockStoreVolumeDropped().HasFillGeneration()) {
        return {.Action = EAction::Fail, .Error = "Missing BlockStore drop fill generation"};
    }
    if (event.HasBlockStoreVolumeAssigned()) {
        const auto& change = event.GetBlockStoreVolumeAssigned();
        if (!change.HasAssigned() || !change.GetTokenVersion()) {
            return {.Action = EAction::Fail, .Error = "Invalid BlockStore assignment"};
        }
        if (change.GetAssigned()) {
            return {.Action = EAction::Fail, .Error = "BlockStore assignment requires a secure mount token on the destination"};
        }
    }
    if ((event.HasFileStoreCreated() && !event.GetFileStoreCreated().GetConfig().GetBlockSize())
        || (event.HasFileStoreAltered() && !event.GetFileStoreAltered().GetConfig().GetBlockSize()))
    {
        return {.Action = EAction::Fail, .Error = "Missing FileStore configuration or zero block size"};
    }
    if (event.HasSolomonVolumeCreated()) {
        const auto& change = event.GetSolomonVolumeCreated();
        if (change.GetUsesAdoptedPartitions()
            || (!change.HasUsesAdoptedPartitions() && change.GetPartitionCount() && !change.GetStorageConfig().ChannelSize()))
        {
            return {.Action = EAction::Fail, .Error = "Adopted Solomon partitions require a destination-local mapping"};
        }
    }
    if (event.HasTestShardSetCreated()) {
        const auto& change = event.GetTestShardSetCreated();
        if (change.GetRequiresStorageServer() || !change.HasCmdInitialize() || change.GetCmdInitialize().HasStorageServerHost()
            || change.GetCmdInitialize().HasStorageServerPort())
        {
            return {.Action = EAction::Fail, .Error = "TestShardSet requires a destination-local storage server"};
        }
    }
    if (event.HasBlobDepotCreated()) {
        const auto& change = event.GetBlobDepotCreated();
        if (change.GetUnsupportedConfig()) {
            return {.Action = EAction::Fail, .Error = "BlobDepot configuration requires local storage or credentials"};
        }
        ui64 channels = 0;
        for (const auto& profile : change.GetChannels()) {
            channels += profile.GetCount();
        }
        if (channels < 3 || channels >= 256) {
            return {.Action = EAction::Fail, .Error = "Invalid BlobDepot channel count"};
        }
    }

    if (IsIndexEvent(event)) {
        const auto validName = [](const TString& name) {
            return name && name != "." && name != ".." && !name.Contains('/') && !NNaming::IsInternalName(name);
        };
        if ((event.HasIndexCreated() && !validName(event.GetIndexCreated().GetDefinition().GetName()))
            || (event.GetIndexCreated().HasReplacedIndex() && (!validName(event.GetIndexCreated().GetReplacedIndex())
                || !event.GetIndexCreated().GetBarrierTxId()))
            || (event.HasIndexDropped() && !validName(event.GetIndexDropped().GetName()))
            || (event.HasIndexRenamed() && (!validName(event.GetIndexRenamed().GetName())
                || !validName(event.GetIndexRenamed().GetNewName())))
            || (event.HasIndexAltered() && !validName(event.GetIndexAltered().GetName())))
        {
            return {.Action = EAction::Fail, .Error = "Invalid logical index name"};
        }
        if (event.HasIndexCreated() && event.GetIndexCreated().GetDefinition().GetType() == NKikimrSchemeOp::EIndexTypeGlobalAsync
            && !AppData()->FeatureFlags.GetEnableAsyncIndexReplication())
        {
            return {.Action = EAction::Skip};
        }
    }

    if (event.HasDatabaseCreated() || event.HasDatabaseDropped() || (IsDatabaseChange(event) && event.GetProducerId() == MakeConsoleID())) {
        const auto srcDatabase = CanonizePath(GetEventsSourceDatabase(replication.GetConfig(), replication.GetDatabase()));
        if (replication.GetSchemeShardId() != AppData()->DomainsInfo->GetDomain()->SchemeRoot || !replication.GetPathId()
            || srcDatabase != "/" + TString(ExtractDomain(event.GetEntity().GetPath().GetPath()))
            || CanonizePath(replication.GetDatabase()) != "/" + TString(ExtractDomain(*dstPath)))
        {
            return {.Action = EAction::Fail, .Error = "Database replication must run between root domains"};
        }
    }

    if (IsDatabaseChange(event)) {
        const auto& source = event.GetEntity().GetPath();
        if (!event.GetProducerId() || !source.GetPathId().GetOwnerId() || !source.GetPathId().GetLocalId()
            || (source.GetPathType() != NKikimrSchemeOp::EPathTypeSubDomain && source.GetPathType() != NKikimrSchemeOp::EPathTypeExtSubDomain)
            || !replication.GetPathId() || source.GetPath() != CanonizePath(source.GetPath()))
        {
            return {.Action = EAction::Fail, .Error = "Invalid database event identity"};
        }
        const auto& endpoint = replication.GetConfig().GetSrcConnectionParams().GetEndpoint();
        const auto& config = AppData()->ReplicationConfig;
        const bool existing = event.GetProducerId() != MakeConsoleID() && AnyOf(config.GetExistingDatabaseMappings(), [&](const auto& mapping) {
            return mapping.GetSourceEndpoint() == endpoint && mapping.GetSourceDatabase() == source.GetPath()
                && mapping.GetDestinationDatabase() == *dstPath && mapping.GetDestinationOwner()
                && TPathId::FromProto(mapping.GetSourceId()) == TPathId::FromProto(source.GetPathId());
        });
        const bool managed = event.GetProducerId() == MakeConsoleID() && AnyOf(config.GetDatabaseMappings(), [&](const auto& mapping) {
            return mapping.GetSourceEndpoint() == endpoint && mapping.GetSourceDirectory() == ExtractParent(source.GetPath())
                && mapping.GetDestinationDirectory() == ExtractParent(*dstPath) && ExtractBase(source.GetPath()) == ExtractBase(*dstPath);
        });
        if (endpoint.empty() || (!existing && !managed)) {
            return {.Action = EAction::Fail, .Error = "Database change requires a matching database mapping and source generation"};
        }
    } else if (event.HasOwnerAltered() || event.HasGrantsAltered() || event.HasUserAttributesAltered()) {
        const auto type = event.GetEntity().GetPath().GetPathType();
        if (type == NKikimrSchemeOp::EPathTypeExtSubDomain || type == NKikimrSchemeOp::EPathTypeSubDomain
            || *dstPath == CanonizePath(replication.GetDatabase()))
        {
            return {.Action = EAction::Fail, .Error = "Database metadata requires a database event with a verified generation"};
        }
    }

    if (event.HasChangefeedCreated()
        && event.GetChangefeedCreated().GetPartitioningMode() != NKikimrSchemeOp::ECdcStreamPartitioningModeDirect)
    {
        return {.Action = EAction::Fail, .Error = "Unsupported partitioning of a user changefeed"};
    }

    const bool transfer = event.HasTransferCreated() || event.HasTransferAltered() || event.HasTransferDropped();
    if (transfer || event.HasAsyncReplicationCreated() || event.HasAsyncReplicationAltered() || event.HasAsyncReplicationDropped()) {
        using TMapping = NKikimrReplication::TReplicationDefaults::TNestedJobMapping;
        const auto kind = transfer ? TMapping::TRANSFER : TMapping::ASYNC_REPLICATION;
        const auto& source = replication.GetConfig().GetSrcConnectionParams();
        const auto& mappings = AppData()->ReplicationConfig.GetNestedJobMappings();
        if (!AnyOf(mappings, [&](const auto& mapping) {
            return mapping.GetKind() == kind && !source.GetEndpoint().empty()
                && mapping.GetSourceEndpoint() == source.GetEndpoint()
                && mapping.GetSourcePath() == event.GetEntity().GetPath().GetPath()
                && mapping.GetDestinationPath() == *dstPath && mapping.GetSourcePath() != *dstPath;
        })) {
            return {.Action = EAction::Skip};
        }
    }

    if (event.HasTransferAltered() || event.HasTransferDropped()
        || event.HasAsyncReplicationAltered() || event.HasAsyncReplicationDropped())
    {
        const auto key = std::make_tuple(rid, targetId, event.GetProducerId(), event.GetEntity().GetPath().GetPathId().GetLocalId());
        const auto* binding = PathBindings.FindPtr(key);
        if (!binding || !binding->Owned) {
            return {.Action = EAction::Skip};
        }
        if (event.GetTransferAltered().GetUnsupportedConfig() || event.GetAsyncReplicationAltered().GetUnsupportedConfig()) {
            return {.Action = EAction::Fail, .Error = "Unsupported nested replication change"};
        }
    }

    const auto sameConnection = [&](const auto& change) {
        const auto& outer = replication.GetConfig().GetSrcConnectionParams();
        const auto& name = change.GetDestination();
        const auto& source = change.GetSource();
        return change.GetEndpoint() == outer.GetEndpoint() && change.GetDatabase() == outer.GetDatabase()
            && !outer.GetEnableSsl() && !name.empty() && name != "." && name != ".."
            && !name.Contains('/') && !NNaming::IsInternalName(name)
            && source.StartsWith(outer.GetDatabase() + "/") && !source.Contains("/../")
            && !source.EndsWith("/..") && !HasInternalName(source);
    };
    if ((event.HasTransferCreated() && !sameConnection(event.GetTransferCreated()))
        || (event.HasAsyncReplicationCreated() && !sameConnection(event.GetAsyncReplicationCreated())))
    {
        return {.Action = EAction::Fail, .Error = "Nested replication requires the same source and a sibling destination"};
    }

    if (event.HasViewCreated() && !event.GetViewCreated().GetPathPrefix().empty()) {
        const auto prefix = CanonizePath(event.GetViewCreated().GetPathPrefix());
        const auto srcDatabase = CanonizePath(GetEventsSourceDatabase(replication.GetConfig(), replication.GetDatabase()));
        const auto dstDatabase = CanonizePath(replication.GetDatabase());
        if (prefix != srcDatabase || !AnyOf(replication.GetConfig().GetSpecific().GetTargets(), [&](const auto& root) {
            return ToSourcePath(root.GetSrcPath(), srcDatabase) == srcDatabase && CanonizePath(root.GetDstPath()) == dstDatabase;
        })) {
            return {.Action = EAction::Fail, .Error = "View path prefix requires a database root mapping"};
        }
    }

    if (handler && handler->RequiresDatabaseRoot() && !(event.HasDatabaseSettingsChanged() && event.GetProducerId() == MakeConsoleID())) {
        const auto srcDatabase = CanonizePath(GetEventsSourceDatabase(replication.GetConfig(), replication.GetDatabase()));
        if (CanonizePath(event.GetEntity().GetPath().GetPath()) != srcDatabase
            || CanonizePath(*dstPath) != CanonizePath(replication.GetDatabase()))
        {
            return {.Action = EAction::Skip};
        }
    }

    TDecision decision{.Action = EAction::Apply, .DstPath = std::move(*dstPath), .Handler = handler};
    if (IsSchemaSync(replication.GetConfig())) {
        return RouteCatalogEvent(replication, event, std::move(decision));
    }
    const bool metadata = IsPathMetadata(event);
    if (event.HasTopicAltered() || metadata) {
        for (const auto* target : replication.GetTargets()) {
            const bool table = metadata && target->GetKind() == TReplication::ETargetKind::Table;
            if ((!table && target->GetKind() != TReplication::ETargetKind::Topic) || target->GetDstPath() != decision.DstPath) {
                continue;
            }
            const auto database = GetEventsSourceDatabase(replication.GetConfig(), replication.GetDatabase());
            if (ToSourcePath(target->GetSrcPath(), database) != ToSourcePath(event.GetEntity().GetPath().GetPath(), database)) {
                return {.Action = EAction::Fail, .Error = TStringBuilder() << "Mismatched replication source for " << decision.DstPath};
            }
            if (target->GetDstState() == TReplication::EDstState::Error) {
                return {.Action = EAction::Fail, .Error = TStringBuilder() << "Failed replication target " << decision.DstPath};
            }
            if (target->GetDstState() != TReplication::EDstState::Ready || !target->GetDstPathId()
                || (!table && (target->GetStreamState() != TReplication::EStreamState::Ready || target->GetStreamConsumerName().empty())))
            {
                return {.Action = EAction::Wait};
            }
            decision.Catalog = TCatalogGuard{
                .PathId = target->GetDstPathId(),
                .MirrorConsumer = table ? TString() : target->GetStreamConsumerName(),
                .SourceProxy = replication.GetYdbProxy(),
                .StaticTopicPath = table ? TString() : ToSourcePath(target->GetSrcPath(), database),
                .AllowMissingOwner = table,
            };
            break;
        }
    }
    return decision;
}

void TSchemeObjectEventDispatcher::Begin(const TWorkerId& worker, ui64 offset,
        const NKikimrSchemeObjectEvents::TEvent& event, const TString& dstPath, TStringBuf encodedEvent)
{
    const auto& path = event.GetEntity().GetPath();
    std::optional<TColumnReplica> table;
    if (event.HasColumnTableCreated() || event.HasColumnTableDropped()) {
        table = TColumnReplica{
            .Source = TPathId::FromProto(path.GetPathId()),
            .CreateTxId = path.GetCreateTxId(),
            .SrcPath = path.GetPath(),
            .DstPath = dstPath,
        };
    }
    InFlight.emplace(std::make_pair(worker.ReplicationId(), worker.TargetId()), TInFlight{
        .Worker = worker,
        .Offset = offset,
        .ProducerId = event.GetProducerId(),
        .SeqNo = event.GetSeqNo(),
        .SrcPathId = ResourceId(event) ? ResourceId(event) : path.GetPathId().GetLocalId(),
        .DstPath = dstPath,
        .Fingerprint = CityHash64WithSeed(encodedEvent, CityHash64(dstPath)),
        .ColumnTable = std::move(table),
        .AlteredColumnTable = event.HasColumnTableAltered() ? TPathId::FromProto(path.GetPathId()) : TPathId(),
    });
}

void TSchemeObjectEventDispatcher::Start(const TReplication& replication, ui64 targetId,
        NKikimrSchemeObjectEvents::TEvent event, const TDecision& decision,
        const TWorkerSession& session, const TActorContext& ctx)
{
    auto it = InFlight.find(std::make_pair(replication.GetId(), targetId));
    if (it == InFlight.end() || it->second.Applier) {
        return;
    }

    ui64 lookupId = it->second.SrcPathId;
    if (event.HasTransferCreated()) {
        lookupId = event.GetTransferCreated().GetOutputId();
    } else if (event.HasColumnTableCreated()) {
        lookupId = event.GetColumnTableCreated().GetSourceStoreId();
    }
    const auto key = std::make_tuple(replication.GetId(), targetId, it->second.ProducerId, lookupId);
    ui64 expected = 0;
    if (const auto* binding = PathBindings.FindPtr(key)) {
        expected = binding->Owned;
        if (!expected && IsPathMetadata(event)) {
            expected = binding->ObservedDirectory;
        }
    }
    if (IsIndexEvent(event)) {
        expected = 0;
        for (const auto* target : replication.GetTargets()) {
            if (target->GetKind() == TReplication::ETargetKind::Table
                && target->GetDstState() == TReplication::EDstState::Ready && target->GetDstPath() == it->second.DstPath)
            {
                expected = target->GetDstPathId().LocalPathId;
                break;
            }
        }
    }
    ui64 expectedNodeId = 0;
    if (ResourceId(event)) {
        const auto& node = event.GetEntity().GetPath().GetPathId();
        if (const auto* expectedNode = PathBindings.FindPtr(std::make_tuple(replication.GetId(), targetId, node.GetOwnerId(), node.GetLocalId()))) {
            expectedNodeId = expectedNode->Owned;
        }
    }
    if (event.HasViewCreated() && !event.GetViewCreated().GetPathPrefix().empty()) {
        event.MutableViewCreated()->SetPathPrefix(CanonizePath(replication.GetDatabase()));
    }
    if (event.HasTopicAltered() && decision.Catalog && replication.GetConfig().GetSchemaSync().GetFollowTopics()) {
        const auto database = GetEventsSourceDatabase(replication.GetConfig(), replication.GetDatabase());
        const auto& path = event.GetEntity().GetPath();
        it->second.TopicProbe = TSchemaSyncState::TEventProbe{
            ToSourcePath(path.GetPath(), database), ToString(path.GetCreateTxId()), TReplication::ETargetKind::Topic};
    }
    if (event.HasTableAltered() && decision.Catalog && decision.Catalog->ColumnsFollowStream) {
        auto& change = *event.MutableTableAltered();
        change.ClearAdded();
        change.ClearDropped();
        change.ClearChangedFamilies();
    }
    const bool directoryRoot = (event.HasDirectoryCreated() || IsPathMetadata(event)) && AnyOf(
        replication.GetConfig().GetSpecific().GetTargets(), [&](const auto& root) {
            const auto database = GetEventsSourceDatabase(replication.GetConfig(), replication.GetDatabase());
            return ToSourcePath(root.GetSrcPath(), database) == ToSourcePath(event.GetEntity().GetPath().GetPath(), database)
                && CanonizePath(root.GetDstPath()) == it->second.DstPath;
        });
    it->second.Applier = ctx.Register(new TSchemeObjectEventApplier(ctx.SelfID, replication.GetSchemeShardId(),
        replication.GetId(), targetId, std::move(event), decision, expected,
        replication.GetPathId(), expectedNodeId, session, it->second.Fingerprint, directoryRoot,
        replication.GetConfig().GetSrcConnectionParams().GetEndpoint()));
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
    auto& previous = LastSeqNo[std::make_tuple(replicationId, targetId, producerId)];
    if (seqNo <= previous) {
        return;
    }
    previous = seqNo;
    db.Table<TProducersTable>().Key(replicationId, targetId, producerId).Update(
        NIceDb::TUpdate<TProducersTable::LastSeqNo>(seqNo));
}

ui64 TSchemeObjectEventDispatcher::FindPath(const TWorkerId& worker, ui64 producerId, ui64 srcPathId) const {
    const auto key = std::make_tuple(worker.ReplicationId(), worker.TargetId(), producerId, srcPathId);
    const auto* binding = PathBindings.FindPtr(key);
    return binding ? binding->Owned : 0;
}

void TSchemeObjectEventDispatcher::SavePath(NIceDb::TNiceDb& db, const TWorkerId& worker, ui64 producerId,
        ui64 srcPathId, ui64 dstPathId, bool observedDirectory)
{
    const auto rid = worker.ReplicationId();
    const auto tid = worker.TargetId();
    const auto key = std::make_tuple(rid, tid, producerId, srcPathId);
    if (dstPathId) {
        const TPathBinding binding{
            .Owned = observedDirectory ? 0 : dstPathId,
            .ObservedDirectory = observedDirectory ? dstPathId : 0,
        };
        PathBindings[key] = binding;
        db.Table<TPathsTable>().Key(rid, tid, producerId, srcPathId).Update(
            NIceDb::TUpdate<TPathsTable::DstPathId>(binding.Owned),
            NIceDb::TUpdate<TPathsTable::ObservedDirectoryId>(binding.ObservedDirectory));
    } else {
        PathBindings.erase(key);
        db.Table<TPathsTable>().Key(rid, tid, producerId, srcPathId).Delete();
    }
}

void TSchemeObjectEventDispatcher::RemoveTarget(NIceDb::TNiceDb& db, ui64 replicationId, ui64 targetId) {
    auto path = PathBindings.lower_bound(std::make_tuple(replicationId, targetId, ui64(0), ui64(0)));
    while (path != PathBindings.end() && std::get<0>(path->first) == replicationId && std::get<1>(path->first) == targetId) {
        db.Table<TPathsTable>().Key(replicationId, targetId, std::get<2>(path->first), std::get<3>(path->first)).Delete();
        path = PathBindings.erase(path);
    }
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
