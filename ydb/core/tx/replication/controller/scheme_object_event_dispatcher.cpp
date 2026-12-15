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
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/naming_conventions/scheme_object_names.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using namespace NSchemeShard;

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
        Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), OperationShard, true));
        Schedule(TDuration::Seconds(30), new TEvents::TEvWakeup(++DatabaseRequest));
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
        if (ev->Get()->Tag != DatabaseRequest) {
            return;
        }
        if (DatabaseOperationId.empty()) {
            return Fail(NKikimrScheme::StatusPreconditionFailed, "Console did not confirm support for database replication");
        }
        auto request = MakeHolder<TEvConsole::TEvGetOperationRequest>();
        request->Record.SetUserToken(DatabaseUserToken);
        request->Record.MutableRequest()->set_id(DatabaseOperationId);
        Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), OperationShard, true));
        Schedule(TDuration::Seconds(30), new TEvents::TEvWakeup(++DatabaseRequest));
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
            Schedule(RetryInterval, new TEvents::TEvWakeup(++DatabaseRequest));
            return;
        }
        if (operation.status() == Ydb::StatusIds::SUCCESS) {
            return Reply(NKikimrScheme::StatusSuccess);
        }
        if (operation.status() == Ydb::StatusIds::UNAVAILABLE || operation.status() == Ydb::StatusIds::OVERLOADED) {
            return Retry();
        }
        Fail(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
            << "Database operation failed at Console with status " << operation.status());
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
        if (dst.GetSelf().GetPathId() != Catalog->PathId.LocalPathId
            || dst.GetSelf().GetSchemeshardId() != Catalog->PathId.OwnerId)
        {
            return false;
        }
        fence.SetPathVersion(dst.GetSelf().GetPathVersion());
        if (Catalog->MirrorConsumer) {
            const auto& config = dst.GetPersQueueGroup().GetPQTabletConfig();
            return config.GetReplicationSourceConsumer() == Catalog->MirrorConsumer
                && config.GetPartitionConfig().GetMirrorFrom().GetConsumer() == Catalog->MirrorConsumer;
        }
        const auto& config = dst.GetTable().GetReplicationConfig();
        return config.HasOwnerPathId() && TPathId::FromProto(config.GetOwnerPathId()) == ReplicationPathId
            && config.GetMode() == NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY;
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
        auto operation = Handler.BuildOperation(Event, DstPath, dst);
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
            if (Event.HasOwnerAltered() || Event.HasGrantsAltered() || Event.HasUserAttributesAltered()) {
                auto& fence = *tx.AddApplyIf();
                fence.SetPathOwnerId(dst.GetSelf().GetSchemeshardId());
                fence.SetPathId(dst.GetSelf().GetPathId());
            }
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
        case NKikimrSchemeOp::ESchemeOpCreateTable:
        case NKikimrSchemeOp::ESchemeOpCreatePersQueueGroup:
        case NKikimrSchemeOp::ESchemeOpCreateView:
        case NKikimrSchemeOp::ESchemeOpCreateSequence:
        case NKikimrSchemeOp::ESchemeOpCreateSecret:
        case NKikimrSchemeOp::ESchemeOpCreateStreamingQuery:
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
            tx.SetFailOnExist(OperationType != NKikimrSchemeOp::ESchemeOpMkDir);
            CreatingPath = true;
            break;
        case NKikimrSchemeOp::ESchemeOpDropTransfer:
        case NKikimrSchemeOp::ESchemeOpDropReplication:
        case NKikimrSchemeOp::ESchemeOpDropCdcStream:
        case NKikimrSchemeOp::ESchemeOpRmDir:
        case NKikimrSchemeOp::ESchemeOpDropTable:
        case NKikimrSchemeOp::ESchemeOpDropPersQueueGroup:
        case NKikimrSchemeOp::ESchemeOpDropView:
        case NKikimrSchemeOp::ESchemeOpDropSequence:
        case NKikimrSchemeOp::ESchemeOpDropSecret:
        case NKikimrSchemeOp::ESchemeOpDropExternalDataSource:
        case NKikimrSchemeOp::ESchemeOpDropExternalTable:
        case NKikimrSchemeOp::ESchemeOpDropStreamingQuery:
        case NKikimrSchemeOp::ESchemeOpDropKesus:
        case NKikimrSchemeOp::ESchemeOpDropBackupCollection:
        case NKikimrSchemeOp::ESchemeOpDropResourcePool:
        case NKikimrSchemeOp::ESchemeOpDropSysView:
            ChangedPathId = 0;
            if (!exists) {
                return Reply(NKikimrScheme::StatusSuccess);
            }
            [[fallthrough]];
        case NKikimrSchemeOp::ESchemeOpAlterTransfer:
        case NKikimrSchemeOp::ESchemeOpAlterReplication:
        case NKikimrSchemeOp::ESchemeOpAlterCdcStream:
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

        if (CreatingPath || ChangedPathId.has_value() || tx.GetReplaceIfExists()
            || OperationType == NKikimrSchemeOp::ESchemeOpAlterCdcStream)
        {
            const auto& id = Event.GetEntity().GetPath().GetPathId();
            if (!Event.GetProducerId() || !id.GetLocalId() || id.GetOwnerId() != Event.GetProducerId()) {
                return Fail(NKikimrScheme::StatusPreconditionFailed, "Invalid source object identity");
            }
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

        if (CreatingPath && record.GetStatus() == NKikimrScheme::StatusAccepted) {
            if (!record.GetPathId()) {
                return Fail(NKikimrScheme::StatusPreconditionFailed, "Create did not return a path id");
            }
            ChangedPathId = record.GetPathId();
        }
        if (record.GetStatus() == NKikimrScheme::StatusAccepted) {
            Accepted = true;
            return AwaitCompletion();
        }

        Finish(record.GetStatus(), record.GetReason());
    }

    void AwaitCompletion() {
        Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvNotifyTxCompletion(TxId), OperationShard, true));
        Become(&TThis::StateExecute);
    }

    void Resume() {
        if (Accepted) {
            return AwaitCompletion();
        }
        AllocateTxId();
    }

    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev) {
        if (ev->Get()->Record.GetTxId() == TxId) {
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

    static bool IsAlreadyApplied(NKikimrSchemeOp::EOperationType type, NKikimrScheme::EStatus status) {
        if (type == NKikimrSchemeOp::ESchemeOpMkDir) {
            return status == NKikimrScheme::StatusAlreadyExists;
        }
        return type == NKikimrSchemeOp::ESchemeOpRmDir && status == NKikimrScheme::StatusPathDoesNotExist;
    }

    void Finish(NKikimrScheme::EStatus status, const TString& reason) {
        if (status == NKikimrScheme::StatusSuccess || IsAlreadyApplied(OperationType, status)) {
            return CompleteSchemeChange();
        }

        Fail(status, reason);
    }

    void Fail(NKikimrScheme::EStatus status, const TString& reason) {
        if (Event.GetProducerId() == MakeConsoleID() && IsDatabaseChange(Event)
            && status == NKikimrScheme::StatusPreconditionFailed && reason.Contains("Database replication owner or generation changed")
            && CatalogRetries < MaxMissingPathRetries)
        {
            ++CatalogRetries;
            return Retry();
        }
        if (Catalog && status == NKikimrScheme::StatusPreconditionFailed && reason.Contains("ApplyIf")
            && CatalogRetries < MaxMissingPathRetries)
        {
            ++CatalogRetries;
            return Retry();
        }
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
            sFunc(TEvents::TEvWakeup, Resume);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void Reply(NKikimrScheme::EStatus status, const TString& error = {}) {
        auto reply = MakeHolder<TEvPrivate::TEvSchemeObjectEventApplied>(ReplicationId, TargetId, status, error);
        reply->ChangedPathId = ChangedPathId;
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
            ui64 expectedPathId, const TPathId& replicationPathId, ui64 expectedNodeId, const TString& sourceEndpoint)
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
    const TString SourceEndpoint;
    TString DatabasePrincipal;
    TPathId DestinationDatabaseId;
    THolder<TEvSchemeShard::TEvModifySchemeTransaction> PendingDatabaseChange;
    TString DatabaseUserToken;
    ui64 DatabaseRequest = 0;
    TString DatabaseOperationId;
    bool CreatingPath = false;
    bool Accepted = false;
    std::optional<ui64> ChangedPathId;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    ui64 TxId = 0;
    TActorId PipeCache;
    NKikimrSchemeOp::EOperationType OperationType = NKikimrSchemeOp::ESchemeOpModifyACL;
    ui32 MissingPathRetries = 0;
    ui32 CatalogRetries = 0;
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
            if (target->GetKind() == TReplication::ETargetKind::Table && !IsSchemaSync(replication.GetConfig())
                && (event.HasTableCreated() || event.HasTableDropped()))
            {
                return std::nullopt;
            }
            if (target->GetKind() == TReplication::ETargetKind::Topic
                && !replication.GetConfig().GetSchemaSync().GetFollowTopics()
                && (event.HasTopicCreated() || event.HasTopicDropped()
                    || (event.HasTopicAltered() && AppData()->FeatureFlags.GetEnableTopicSchemaReplication())))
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

TDecision RouteCatalogEvent(TReplication& replication, const NKikimrSchemeObjectEvents::TEvent& event,
        TDecision decision)
{
    using EKind = TReplication::ETargetKind;
    const auto& path = event.GetEntity().GetPath();
    const bool metadata = event.HasGrantsAltered() || event.HasOwnerAltered() || event.HasUserAttributesAltered();
    const bool table = event.HasTableCreated() || event.HasTableDropped() || event.HasTableAltered()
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
            } else if (event.HasTopicAltered() && AppData()->FeatureFlags.GetEnableTopicSchemaReplication()) {
                decision.Action = EAction::Skip;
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

    auto paths = db.Table<TPathsTable>().Select();
    if (!paths.IsReady()) {
        return false;
    }
    while (!paths.EndOfSet()) {
        const auto key = std::make_tuple(paths.GetValue<TPathsTable::ReplicationId>(), paths.GetValue<TPathsTable::TargetId>(),
            paths.GetValue<TPathsTable::ProducerId>(), paths.GetValue<TPathsTable::SrcPathId>());
        CreatedPaths[key] = paths.GetValue<TPathsTable::DstPathId>();
        if (!paths.Next()) {
            return false;
        }
    }
    return true;
}

void TSchemeObjectEventDispatcher::Clear() {
    CreatedPaths.clear();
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
        TReplication& replication, ui64 targetId, const NKikimrSchemeObjectEvents::TEvent& event) const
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

    if (event.HasTransferAltered() || event.HasTransferDropped()
        || event.HasAsyncReplicationAltered() || event.HasAsyncReplicationDropped())
    {
        const auto key = std::make_tuple(rid, targetId, event.GetProducerId(), event.GetEntity().GetPath().GetPathId().GetLocalId());
        if (!CreatedPaths.contains(key)) {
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

    if (handler->RequiresDatabaseRoot() && !(event.HasDatabaseSettingsChanged() && event.GetProducerId() == MakeConsoleID())) {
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
    if (event.HasTopicAltered()) {
        for (const auto* target : replication.GetTargets()) {
            if (target->GetKind() == TReplication::ETargetKind::Topic && target->GetDstPath() == decision.DstPath) {
                if (target->GetDstState() != TReplication::EDstState::Ready || !target->GetDstPathId()) {
                    return {.Action = EAction::Wait};
                }
                decision.Catalog = TCatalogGuard{target->GetDstPathId(), target->GetStreamConsumerName()};
                break;
            }
        }
    }
    return decision;
}

void TSchemeObjectEventDispatcher::Begin(const TWorkerId& worker, ui64 offset,
        const NKikimrSchemeObjectEvents::TEvent& event, const TString& dstPath)
{
    InFlight.emplace(std::make_pair(worker.ReplicationId(), worker.TargetId()), TInFlight{
        .Worker = worker,
        .Offset = offset,
        .ProducerId = event.GetProducerId(),
        .SeqNo = event.GetSeqNo(),
        .SrcPathId = ResourceId(event) ? ResourceId(event) : event.GetEntity().GetPath().GetPathId().GetLocalId(),
        .DstPath = dstPath,
    });
}

void TSchemeObjectEventDispatcher::Start(const TReplication& replication, ui64 targetId,
        NKikimrSchemeObjectEvents::TEvent event, const TDecision& decision, const TActorContext& ctx)
{
    auto it = InFlight.find(std::make_pair(replication.GetId(), targetId));
    if (it == InFlight.end() || it->second.Applier) {
        return;
    }

    const ui64 lookupId = event.HasTransferCreated() ? event.GetTransferCreated().GetOutputId() : it->second.SrcPathId;
    const auto key = std::make_tuple(replication.GetId(), targetId, it->second.ProducerId, lookupId);
    const auto* expected = CreatedPaths.FindPtr(key);
    ui64 expectedNodeId = 0;
    if (ResourceId(event)) {
        const auto& node = event.GetEntity().GetPath().GetPathId();
        if (const auto* expectedNode = CreatedPaths.FindPtr(std::make_tuple(replication.GetId(), targetId, node.GetOwnerId(), node.GetLocalId()))) {
            expectedNodeId = *expectedNode;
        }
    }
    if (event.HasViewCreated() && !event.GetViewCreated().GetPathPrefix().empty()) {
        event.MutableViewCreated()->SetPathPrefix(CanonizePath(replication.GetDatabase()));
    }
    if (event.HasTableAltered() && decision.Catalog && decision.Catalog->ColumnsFollowStream) {
        auto& change = *event.MutableTableAltered();
        change.ClearAdded();
        change.ClearDropped();
        change.ClearChangedFamilies();
    }
    it->second.Applier = ctx.Register(new TSchemeObjectEventApplier(ctx.SelfID, replication.GetSchemeShardId(),
        replication.GetId(), targetId, std::move(event), decision, expected ? *expected : 0,
        replication.GetPathId(), expectedNodeId, replication.GetConfig().GetSrcConnectionParams().GetEndpoint()));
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

void TSchemeObjectEventDispatcher::SavePath(NIceDb::TNiceDb& db, const TWorkerId& worker, ui64 producerId,
        ui64 srcPathId, ui64 dstPathId)
{
    const auto rid = worker.ReplicationId();
    const auto tid = worker.TargetId();
    const auto key = std::make_tuple(rid, tid, producerId, srcPathId);
    if (dstPathId) {
        CreatedPaths[key] = dstPathId;
        db.Table<TPathsTable>().Key(rid, tid, producerId, srcPathId)
            .Update<TPathsTable::DstPathId>(dstPathId);
    } else {
        CreatedPaths.erase(key);
        db.Table<TPathsTable>().Key(rid, tid, producerId, srcPathId).Delete();
    }
}

void TSchemeObjectEventDispatcher::RemoveTarget(NIceDb::TNiceDb& db, ui64 replicationId, ui64 targetId) {
    auto path = CreatedPaths.lower_bound(std::make_tuple(replicationId, targetId, ui64(0), ui64(0)));
    while (path != CreatedPaths.end() && std::get<0>(path->first) == replicationId && std::get<1>(path->first) == targetId) {
        db.Table<TPathsTable>().Key(replicationId, targetId, std::get<2>(path->first), std::get<3>(path->first)).Delete();
        path = CreatedPaths.erase(path);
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
