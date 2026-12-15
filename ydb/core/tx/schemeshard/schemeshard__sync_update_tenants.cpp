#include "schemeshard_impl.h"
#include "schemeshard__scheme_object_events.h"

#include <ydb/core/tablet/tablet_exception.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr {
namespace NSchemeShard {

using namespace NTabletFlatExecutor;

struct TSchemeShard::TTxSyncTenant : public TSchemeShard::TRwTxBase {
    TPathId PathId;
    TEvSchemeShard::TEvSyncTenantSchemeShard::TPtr Ev;
    TSideEffects SideEffects;

    TTxSyncTenant(TSelf *self, TPathId pathId, TEvSchemeShard::TEvSyncTenantSchemeShard::TPtr& ev)
        : TRwTxBase(self)
          , PathId(pathId)
          , Ev(ev)
    {}

    TTxType GetTxType() const override { return TXTYPE_SYNC_TENANT; }

    NKikimrScheme::EStatus SyncDatabaseOwner(TTransactionContext& txc) {
        const auto& record = Ev->Get()->Record;
        const auto& state = record.GetDatabaseOwnerState();
        const auto& link = Self->SubDomainsLinks.GetLink(PathId);
        const auto& domain = *Self->SubDomains.at(PathId);
        const auto& current = domain.DatabaseOwnerState;
        if (link.ActorId != Ev->Sender || link.Generation != record.GetGeneration()
            || state.GetGeneration() != record.GetGeneration()
            || domain.GetTenantSchemeShardID() != TTabletId(record.GetTabletID())
            || domain.DatabaseReplicationOwner != record.GetDatabaseReplicationOwner()
            || state.GetGeneration() < current.GetGeneration()
            || (state.GetGeneration() == current.GetGeneration() && state.GetRevision() < current.GetRevision()))
        {
            return NKikimrScheme::StatusPreconditionFailed;
        }
        if (current.GetRevoked()
            || (state.GetRevoked() && (!state.GetCommittedTxId() || state.GetCommittedTxId() != current.GetPendingTxId())))
        {
            return NKikimrScheme::StatusPreconditionFailed;
        }
        if (state.GetPendingTxId()) {
            auto path = TPath::Init(PathId, Self);
            if (!Self->IsDatabaseReplica(path) || state.GetRevoked() || Self->IsReadOnlyMode) {
                return NKikimrScheme::StatusPreconditionFailed;
            }
            if (path.IsUnderOperation()) {
                return NKikimrScheme::StatusMultipleModifications;
            }
        }
        if (state.GetGeneration() == current.GetGeneration() && state.GetRevision() == current.GetRevision()) {
            return state.GetPendingTxId() == current.GetPendingTxId()
                ? NKikimrScheme::StatusSuccess : NKikimrScheme::StatusPreconditionFailed;
        }
        if (state.GetRevision() || state.GetRevoked() || current.GetPendingTxId()) {
            NIceDb::TNiceDb db(txc.DB);
            Self->PersistDatabaseOwnerState(db, PathId, state);
        }
        return NKikimrScheme::StatusSuccess;
    }

    void DoExecute(TTransactionContext &txc, const TActorContext &ctx) override {
        YDB_LOG_DEBUG_CTX(ctx, "TTxSyncTenant DoExecute",
            {"pathId", PathId},
            {"schemeshard", Self->TabletID()},
        );
        Y_ABORT_UNLESS(Self->IsDomainSchemeShard);
        if (!Self->SubDomains.contains(PathId) || !Self->PathsById.contains(PathId) || Self->PathsById.at(PathId)->Dropped()) {
            return;
        }

        const auto& record = Ev->Get()->Record;
        if (record.HasDatabaseOwnerState()) {
            const auto status = SyncDatabaseOwner(txc);
            if (record.GetDatabaseOwnerState().GetPendingTxId()) {
                auto reply = MakeHolder<TEvSchemeShard::TEvUpdateTenantSchemeShard>(Self->TabletID(), Self->Generation());
                *reply->Record.MutablePreparedDatabaseOwner() = record.GetDatabaseOwnerState();
                reply->Record.SetDatabaseOwnerStatus(status);
                SideEffects.Send(Ev->Sender, reply.Release());
            }
        }
        SideEffects.UpdateTenants({PathId});
        SideEffects.ApplyOnExecute(Self, txc, ctx);
    }
    void DoComplete(const TActorContext &ctx) override {
        YDB_LOG_DEBUG_CTX(ctx, "TTxSyncTenant DoComplete",
            {"pathId", PathId},
            {"schemeshard", Self->TabletID()},
        );
        SideEffects.ApplyOnComplete(Self, ctx);
    }
};

NTabletFlatExecutor::ITransaction* TSchemeShard::CreateTxSyncTenant(TPathId pathId, TEvSchemeShard::TEvSyncTenantSchemeShard::TPtr& ev) {
    return new TTxSyncTenant(this, pathId, ev);
}

struct TSchemeShard::TTxUpdateTenant : public TSchemeShard::TRwTxBase {
    TEvSchemeShard::TEvUpdateTenantSchemeShard::TPtr Ev;
    THolder<TEvSchemeShard::TEvSyncTenantSchemeShard> SyncEv;
    TSideEffects SideEffects;

    TTxUpdateTenant(TSelf *self, TEvSchemeShard::TEvUpdateTenantSchemeShard::TPtr &ev)
        : TRwTxBase(self)
          , Ev(ev)
    {}

    TTxType GetTxType() const override { return TXTYPE_UPDATE_TENANT; }

    bool HasSync() {
        return bool(SyncEv);
    }

    void MakeSync() {
        if (!SyncEv) {
            SyncEv = Self->ParentDomainLink.MakeSyncMsg();
        }
    }

    TEvSchemeShard::TEvSyncTenantSchemeShard* ReleaseSync() {
        Y_ABORT_UNLESS(HasSync());
        return SyncEv.Release();
    }

    void DoExecute(TTransactionContext &txc, const TActorContext &ctx) override {
        NIceDb::TNiceDb db(txc.DB);
        const auto& record = Ev->Get()->Record;

        YDB_LOG_DEBUG_CTX(ctx, "TTxUpdateTenant DoExecute",
            {"message", record.ShortDebugString()},
            {"schemeshard", Self->TabletID()},
        );

        Y_ABORT_UNLESS(!Self->IsDomainSchemeShard);
        Y_ABORT_UNLESS(record.GetTabletId() == Self->ParentDomainId.OwnerId);

        if (record.GetEffectiveACLVersion() > Self->ParentDomainEffectiveACLVersion) {
            Self->ParentDomainOwner = record.GetOwner();
            Self->ParentDomainEffectiveACL = record.GetEffectiveACL();
            Self->ParentDomainEffectiveACLVersion = record.GetEffectiveACLVersion();
            Self->ParentDomainCachedEffectiveACL.Init(Self->ParentDomainEffectiveACL);

            Self->PersistParentDomainEffectiveACL(db, record.GetOwner(), record.GetEffectiveACL(), record.GetEffectiveACLVersion());
            for (const TPathId pathId : Self->ListSubTree(Self->RootPathId(), ctx)) {
                SideEffects.PublishToSchemeBoard(InvalidOperationId, pathId);
            }

            MakeSync();
        }

        TSubDomainInfo::TPtr subdomain = Self->SubDomains.at(Self->RootPathId());
        if (record.GetSubdomainVersion() > subdomain->GetVersion()) {
            TStoragePools storagePools(record.GetStoragePools().begin(), record.GetStoragePools().end());
            subdomain->SetStoragePools(storagePools, record.GetSubdomainVersion());

            if (record.HasDeclaredSchemeQuotas()) {
                subdomain->ApplyDeclaredSchemeQuotas(record.GetDeclaredSchemeQuotas(), ctx.Now());
                // Note: subdomain version is persisted in PersistStoragePools below
                Self->PersistSubDomainDeclaredSchemeQuotas(db, Self->RootPathId(), *subdomain);
                Self->PersistSubDomainSchemeQuotas(db, Self->RootPathId(), *subdomain);
            }

            if (record.HasDatabaseQuotas()) {
                subdomain->SetDatabaseQuotas(record.GetDatabaseQuotas(), Self);
                // Note: subdomain version is persisted in PersistStoragePools below
                Self->PersistSubDomainDatabaseQuotas(db, Self->RootPathId(), *subdomain);
            }

            NKikimrSchemeObjectEvents::TDatabaseAltered change;
            if (record.HasSchemeLimits()) {
                const auto& limits = record.GetSchemeLimits();
                const auto& previous = subdomain->GetSchemeLimits();
                if (limits.HasMaxPaths() && limits.GetMaxPaths() != previous.MaxPaths) {
                    change.SetMaxPaths(limits.GetMaxPaths());
                }
                if (limits.HasMaxShards() && limits.GetMaxShards() != previous.MaxShards) {
                    change.SetMaxShards(limits.GetMaxShards());
                }
                if (limits.HasMaxShardsInPath() && limits.GetMaxShardsInPath() != previous.MaxShardsInPath) {
                    change.SetMaxShardsInPath(limits.GetMaxShardsInPath());
                }
                if (limits.HasMaxChildrenInDir() && limits.GetMaxChildrenInDir() != previous.MaxChildrenInDir) {
                    change.SetMaxChildrenInDir(limits.GetMaxChildrenInDir());
                }
                subdomain->MergeSchemeLimits(record.GetSchemeLimits(), Self);
                Self->PersistSchemeLimits(db, Self->RootPathId(), *subdomain);
            }

            if (record.HasAuditSettings()) {
                subdomain->SetAuditSettings(record.GetAuditSettings());
                Self->PersistSubDomainAuditSettings(db, Self->RootPathId(), *subdomain);
            }

            if (record.HasServerlessComputeResourcesMode()) {
                subdomain->SetServerlessComputeResourcesMode(record.GetServerlessComputeResourcesMode());
                Self->PersistSubDomainServerlessComputeResourcesMode(db, Self->RootPathId(), *subdomain);
            }

            if (record.HasTablesMetricsLevel()) {
                if (subdomain->GetTablesMetricsLevel() != record.GetTablesMetricsLevel()) {
                    change.SetTablesMetricsLevel(record.GetTablesMetricsLevel());
                }
                subdomain->SetTablesMetricsLevel(record.GetTablesMetricsLevel());
                Self->PersistSubDomainTablesMetricsLevel(db, Self->RootPathId(), *subdomain);
            }
            const auto root = TPath::Init(Self->RootPathId(), Self);
            if (change.ByteSizeLong() && !subdomain->DatabaseReplicationOwner
                && Self->AreSchemeObjectEventsEnabledFor(root) && !IsDatabaseSnapshotSource(root.PathString()))
            {
                auto event = Self->SchemeObjectEventsOutbox.Publish<Schema>(db,
                    NSchemeObjectEvents::TPathKey{Self->ParentDomainId, root.PathString(),
                        ui64(root.Base()->CreateTxId), NKikimrSchemeOp::EPathTypeExtSubDomain},
                    record.GetSubdomainVersion(), std::move(change), Self->GetSchemeObjectEventTopic());
                SideEffects.Send(Self->SchemeObjectEventSender,
                    new NSchemeObjectEvents::TEvSchemeObjectEvents::TEvEnqueue(TVector<NSchemeObjectEvents::TOutboxRecord>{std::move(event)}));
            }

            Self->PersistStoragePools(db, Self->RootPathId(), *subdomain);
            SideEffects.PublishToSchemeBoard(InvalidOperationId, Self->RootPathId());
            MakeSync();
        }

        TPathElement::TPtr path = Self->PathsById.at(Self->RootPathId());
        if (record.GetUserAttributesVersion() > path->UserAttrs->AlterVersion) {
            const auto previous = path->UserAttrs;
            {
                TString errStr;
                TUserAttributes::TPtr userAttrs = new TUserAttributes(record.GetUserAttributesVersion());
                bool isOk = userAttrs->ApplyPatch(EUserAttributesOp::SyncUpdateTenants, record.GetUserAttributes(), errStr);
                Y_VERIFY_S(isOk, errStr);
                path->UserAttrs->AlterData = userAttrs;
            }

            Self->ApplyAndPersistUserAttrs(db, path->PathId);
            const auto root = TPath::Init(Self->RootPathId(), Self);
            if (previous->Attrs != path->UserAttrs->Attrs && !subdomain->DatabaseReplicationOwner
                && Self->AreSchemeObjectEventsEnabledFor(root) && !IsDatabaseSnapshotSource(root.PathString()))
            {
                auto event = Self->SchemeObjectEventsOutbox.Publish<Schema>(db,
                    NSchemeObjectEvents::TPathKey{Self->ParentDomainId, root.PathString(),
                        ui64(path->CreateTxId), NKikimrSchemeOp::EPathTypeExtSubDomain},
                    path->UserAttrs->AlterVersion, MakeUserAttributesAltered(*previous, *path->UserAttrs),
                    Self->GetSchemeObjectEventTopic());
                SideEffects.Send(Self->SchemeObjectEventSender,
                    new NSchemeObjectEvents::TEvSchemeObjectEvents::TEvEnqueue(TVector<NSchemeObjectEvents::TOutboxRecord>{std::move(event)}));
            }
            SideEffects.PublishToSchemeBoard(InvalidOperationId, Self->RootPathId());
            MakeSync();
        }

        auto addPrivateShard = [&] (TTabletId tabletId, TTabletTypes::EType tabletType) {
            const auto shardIdx = Self->RegisterShardInfo(
                TShardInfo(InvalidTxId, Self->RootPathId(), tabletType)
                    .WithTabletID(tabletId));
            Self->PersistUpdateNextShardIdx(db);

            Self->PersistShardMapping(db, shardIdx, tabletId, Self->RootPathId(), InvalidTxId, tabletType);

            Y_ABORT_UNLESS(record.GetSubdomainVersion() >= subdomain->GetVersion());
            if (record.GetSubdomainVersion() > subdomain->GetVersion()) {
                subdomain->SetVersion(record.GetSubdomainVersion());
            }

            subdomain->AddPrivateShard(shardIdx);
            subdomain->AddInternalShard(shardIdx, Self);

            subdomain->Initialize(Self->ShardInfos);
            Self->PersistSubDomain(db, Self->RootPathId(), *subdomain);

            path->IncShardsInside(1);

            SideEffects.PublishToSchemeBoard(InvalidOperationId, Self->RootPathId());
            MakeSync();
        };

        if (record.HasTenantHive()) {
            TTabletId tenantHive = TTabletId(record.GetTenantHive());
            if (!subdomain->GetTenantHiveID()) {
                addPrivateShard(tenantHive, ETabletType::Hive);
            }
            Y_ABORT_UNLESS(tenantHive == subdomain->GetTenantHiveID());
        }

        if (record.HasTenantSysViewProcessor()) {
            TTabletId tenantSVP = TTabletId(record.GetTenantSysViewProcessor());
            if (!subdomain->GetTenantSysViewProcessorID()) {
                addPrivateShard(tenantSVP, ETabletType::SysViewProcessor);
            }
            Y_ABORT_UNLESS(tenantSVP == subdomain->GetTenantSysViewProcessorID());
        }

        if (record.HasTenantStatisticsAggregator()) {
            TTabletId tenantSA = TTabletId(record.GetTenantStatisticsAggregator());
            if (!subdomain->GetTenantStatisticsAggregatorID()) {
                addPrivateShard(tenantSA, ETabletType::StatisticsAggregator);
            }
            Y_ABORT_UNLESS(tenantSA == subdomain->GetTenantStatisticsAggregatorID());
        }

        if (record.HasTenantGraphShard()) {
            TTabletId tenantGS = TTabletId(record.GetTenantGraphShard());
            if (!subdomain->GetTenantGraphShardID()) {
                addPrivateShard(tenantGS, ETabletType::GraphShard);
            }
            Y_ABORT_UNLESS(tenantGS == subdomain->GetTenantGraphShardID());
        }

        if (record.HasTenantBackupController()) {
            TTabletId tenantSA = TTabletId(record.GetTenantBackupController());
            if (!subdomain->GetTenantBackupControllerID()) {
                addPrivateShard(tenantSA, ETabletType::BackupController);
            }
            Y_ABORT_UNLESS(tenantSA == subdomain->GetTenantBackupControllerID());
        }

        if (record.HasTenantWasmCompileController()) {
            TTabletId tenantWCC = TTabletId(record.GetTenantWasmCompileController());
            if (!subdomain->GetTenantWasmCompileControllerID()) {
                addPrivateShard(tenantWCC, ETabletType::WasmCompileController);
            }
            Y_ABORT_UNLESS(tenantWCC == subdomain->GetTenantWasmCompileControllerID());
        }

        if (record.HasUpdateTenantRootACL()) {
            // KIKIMR-10699: transfer tenants root ACL from GSS to the TSS
            // here TSS sees the ACL from GSS
            // TSS add all the ACL from GSS to self tenant root
            NACLib::TACL tenantRootACL(record.GetUpdateTenantRootACL());

            // this is just a transformation ACL to TDiffACL
            NACLib::TDiffACL diffACL;
            for (auto ace: tenantRootACL.GetACE()) {
                diffACL.AddAccess(ace);
            }

            TString prevACL = path->ACL;
            // and this is the applying them to self tenant root ACL
            path->ApplyACL(diffACL.SerializeAsString());

            if (prevACL != path->ACL) {
                ++path->ACLVersion;
                Self->PersistACL(db, path);

                for (const TPathId pathId : Self->ListSubTree(Self->RootPathId(), ctx)) {
                    SideEffects.PublishToSchemeBoard(InvalidOperationId, pathId);
                }

                MakeSync();
            }
        }

        if (HasSync()) {
            PublishDatabaseSnapshot(Self, SideEffects, TPath::Init(Self->RootPathId(), Self));
            SideEffects.Send(Ev->Sender, ReleaseSync());
        }

        SideEffects.ApplyOnExecute(Self, txc, ctx);
    }

    void DoComplete(const TActorContext &ctx) override {
        SideEffects.ApplyOnComplete(Self, ctx);
    }
};

NTabletFlatExecutor::ITransaction* TSchemeShard::CreateTxUpdateTenant(TEvSchemeShard::TEvUpdateTenantSchemeShard::TPtr& ev) {
    return new TTxUpdateTenant(this, ev);
}

}}

#undef YDB_LOG_THIS_FILE_COMPONENT
