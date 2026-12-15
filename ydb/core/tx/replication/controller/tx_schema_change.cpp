#include "controller_impl.h"
#include "dst_schema_changer.h"
#include "target_discoverer.h"
#include "target_table.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/tx/replication/common/family_settings.h>
#include <ydb/core/tx/replication/common/schema_change.h>
#include <ydb/core/tx/replication/controller/protos/schema_barrier.pb.h>

#include <contrib/libs/zstd/include/zstd.h>

#include <util/generic/algorithm.h>

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

using TFamily = NKikimrReplication::TSchemaChange::TFamily;

bool IsValidSchemaChange(const NKikimrReplication::TSchemaChange& schema) {
    if (schema.HasPreviousPrimaryKeySize() && (schema.HasReplacedIndex() || !schema.GetPreviousPrimaryKeySize()
        || schema.GetPreviousPrimaryKeySize() >= schema.PrimaryKeyColumnNamesSize()
        || !schema.GetVersion().GetStep() || !schema.GetVersion().GetTxId()
        || schema.GetColumnConstraintsChanged() || schema.ChangefeedIdsSize() || schema.HasTruncatedTableId()
        || schema.GetIndexes().ItemsSize()
        || schema.HasChecksumCheckpoint() || schema.HasChecksumResult()))
    {
        return false;
    }
    if (schema.HasChecksumResult() || schema.HasChecksumCheckpoint()) {
        const auto& metadata = schema.HasChecksumResult() ? schema.GetChecksumResult().GetMeta() : schema.GetChecksumCheckpoint().GetMeta();
        return schema.HasVersion()
            && metadata.GetSnapshotStep()
            && metadata.GetSnapshotTxId()
            && TRowVersion::FromProto(schema.GetVersion()) == TRowVersion(metadata.GetSnapshotStep(), metadata.GetSnapshotTxId())
            && (!schema.HasChecksumResult()
                || schema.GetChecksumResult().GetStatus() != Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
    }
    if (!schema.HasVersion() || TRowVersion::FromProto(schema.GetVersion()).IsMax() || !schema.GetSourceSchemaVersion()) {
        return false;
    }

    if (schema.HasReplacedIndex() && (schema.GetReplacedIndex().empty() || !schema.GetIndexes().ItemsSize()
        || schema.GetReplacedIndex() == "." || schema.GetReplacedIndex() == ".."
        || schema.GetReplacedIndex().Contains('/') || schema.ChangefeedIdsSize()
        || schema.HasTruncatedTableId() || schema.GetColumnConstraintsChanged()))
    {
        return false;
    }

    if (!schema.ColumnsSize() || !schema.PrimaryKeyColumnNamesSize()) {
        return false;
    }

    THashSet<TString> families;
    if (schema.FamiliesSize()) {
        for (const auto& family : schema.GetFamilies()) {
            if (!family.GetName() || !families.insert(family.GetName()).second) {
                return false;
            }

            if (!IsValidCompression(family.GetCompression()) || !IsValidCacheMode(family.GetCacheMode())) {
                return false;
            }

            if (family.HasCompressionLevel()) {
                if (family.GetCompression() != TFamily::COMPRESSION_ZSTD) {
                    return false;
                }
                if (family.GetCompressionLevel() > static_cast<ui32>(ZSTD_maxCLevel())) {
                    return false;
                }
            }

            if (family.HasMedia() && family.GetMedia().empty()) {
                return false;
            }
        }

        if (!families.contains(DefaultFamilyName)) {
            return false;
        }
    }

    THashSet<TString> columns;
    for (const auto& column : schema.GetColumns()) {
        if (!column.GetName() || !column.GetType() || !columns.insert(column.GetName()).second) {
            return false;
        }

        if (schema.FamiliesSize() && !families.contains(column.GetFamily())) {
            return false;
        }

        if (!schema.FamiliesSize() && column.HasFamily()) {
            return false;
        }
    }

    THashSet<TString> tablePrimaryKeyColumns;
    for (const auto& key : schema.GetPrimaryKeyColumnNames()) {
        if (!columns.contains(key)) {
            return false;
        }
        tablePrimaryKeyColumns.insert(key);
    }

    THashSet<TString> indexes;
    for (const auto& index : schema.GetIndexes().GetItems()) {
        if (!index.GetName() || !index.GetType() || !index.IndexColumnsSize() || !indexes.insert(index.GetName()).second) {
            return false;
        }

        if (!IsValidIndexColumns(index, columns, tablePrimaryKeyColumns)) {
            return false;
        }
    }

    return true;
}

bool IsNewerSchemaChange(const NKikimrReplication::TSchemaChange& lhs, const NKikimrReplication::TSchemaChange& rhs) {
    const auto l = TRowVersion::FromProto(lhs.GetVersion());
    const auto r = TRowVersion::FromProto(rhs.GetVersion());
    if (l != r) {
        return l > r;
    }
    return lhs.GetSourceSchemaVersion() > rhs.GetSourceSchemaVersion();
}

bool IsGlobalConsistency(const TReplication& replication) {
    return replication.GetConfig().GetConsistencySettings().GetLevelCase()
        == NKikimrReplication::TConsistencySettings::kGlobal;
}

bool StopsRowCatalog(const TReplication& replication) {
    return IsSchemaSync(replication.GetConfig()) && replication.GetConfig().GetConsistencySettings().HasRow()
        && (replication.GetDesiredState() == TReplication::EState::Paused
            || replication.GetDesiredState() == TReplication::EState::Done);
}

enum class ESchemaChangeRelation {
    Same,
    Older,
    Newer,
    Conflict,
};

ESchemaChangeRelation CompareSchemaChanges(
        const NKikimrReplication::TSchemaChange& reported,
        const NKikimrReplication::TSchemaChange& barrier)
{
    if (IsSameSchemaChange(reported, barrier)) {
        return ESchemaChangeRelation::Same;
    }

    if (IsNewerSchemaChange(reported, barrier)) {
        return ESchemaChangeRelation::Newer;
    }
    if (IsNewerSchemaChange(barrier, reported)) {
        return ESchemaChangeRelation::Older;
    }
    return ESchemaChangeRelation::Conflict;
}

enum class ESchemaReportStage {
    Observed,
    Applied,
    Completed,
};

ESchemaReportStage GetSchemaReportStage(const NKikimrReplication::TEvSchemaChangeReport& record) {
    if (record.GetCompleted()) {
        return ESchemaReportStage::Completed;
    }
    if (record.GetApplied()) {
        return ESchemaReportStage::Applied;
    }
    return ESchemaReportStage::Observed;
}

void SaveSchemaBarrierWorker(NIceDb::TNiceDb& db, const TWorkerId& id) {
    using Schema = TControllerSchema;
    db.Table<Schema::SchemaBarrierWorkers>()
        .Key(id.ReplicationId(), id.TargetId(), id.WorkerId())
        .Update(
            NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Reported>(false),
            NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Applied>(false),
            NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Completed>(false),
            NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Offset>(0),
            NIceDb::TUpdate<Schema::SchemaBarrierWorkers::IndexMetadata>(false));
}

void DeleteSchemaBarrierWorker(NIceDb::TNiceDb& db, const TWorkerId& id) {
    using Schema = TControllerSchema;
    db.Table<Schema::SchemaBarrierWorkers>().Key(id.ReplicationId(), id.TargetId(), id.WorkerId()).Delete();
}

} // anonymous namespace

bool TController::IsReadingWorker(const TWorkerId& id) const {
    if (SplitMergeTransitions.IsParentRemovalRequested(id) || SplitMergeTransitions.IsTransitionCompleted(id)) {
        return false;
    }

    const auto worker = Workers.find(id);
    return worker == Workers.end() || !worker->second.IsDataEnded();
}

void TController::AddReadingSchemaBarrierWorker(TSchemaBarrier& barrier, const TWorkerId& id, NIceDb::TNiceDb& db) {
    if (IsReadingWorker(id) && barrier.ExpectedWorkers.insert(id).second) {
        SaveSchemaBarrierWorker(db, id);
    }

    const auto worker = Workers.find(id);
    if (worker != Workers.end()) {
        for (const auto& child : worker->second.GetChildren()) {
            AddReadingSchemaBarrierWorker(barrier, child, db);
        }
    }
}

bool TController::EraseSchemaBarrierWorker(const TWorkerId& id, NIceDb::TNiceDb& db, const TActorContext& ctx) {
    const auto key = std::make_pair(id.ReplicationId(), id.TargetId());
    const auto it = SchemaBarriers.find(key);
    if (it == SchemaBarriers.end() || !it->second.ExpectedWorkers.contains(id)) {
        return false;
    }

    it->second.EraseWorker(id);
    DeleteSchemaBarrierWorker(db, id);
    return AdvanceCollectingSchemaBarrier(key, it->second, db, ctx);
}

const TVector<ui64>& TController::TSchemaBarrier::FreezeWriteTxIdsBeforeSchemaChange(const TAssignedTxIds& assignedTxIds) {
    if (WriteTxIdsBeforeSchemaChange.empty()) {
        for (const auto& [_, writeTxId] : assignedTxIds) {
            WriteTxIdsBeforeSchemaChange.push_back(writeTxId);
        }
    }
    return WriteTxIdsBeforeSchemaChange;
}

bool TController::AdvanceCollectingSchemaBarrier(
        const std::pair<ui64, ui64>& key,
        TSchemaBarrier& barrier,
        NIceDb::TNiceDb& db,
        const TActorContext& ctx)
{
    if (barrier.Phase != ESchemaBarrierPhase::Collecting || barrier.ExpectedWorkers.empty()
        || barrier.ReportedWorkers.size() != barrier.ExpectedWorkers.size())
    {
        return false;
    }

    YDB_LOG_NOTICE_CTX(ctx, "Schema barrier fully collected",
        {"replicationId", key.first},
        {"targetId", key.second},
        {"workers", barrier.ExpectedWorkers.size()});

    NKikimrReplicationController::TSchemaBarrierFlushTxIds snapshot;
    const auto replication = Find(key.first);
    if (replication && IsGlobalConsistency(*replication) && !replication->HasExactSchemaVersions()
        && (!barrier.Schema.HasIndexes() || barrier.Schema.ChangefeedIdsSize()))
    {
        const auto& ids = barrier.FreezeWriteTxIdsBeforeSchemaChange(GlobalWriteTxs.GetAssignedTxIds());
        snapshot.MutableWriteTxIds()->Assign(ids.begin(), ids.end());
    }

    barrier.Phase = ESchemaBarrierPhase::Altering;
    db.Table<Schema::Targets>().Key(key.first, key.second).Update(
        NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(barrier.Phase)),
        NIceDb::TUpdate<Schema::Targets::SchemaBarrierFlushTxIds>(snapshot.SerializeAsString()));
    return true;
}

void TController::StartCollectedSchemaBarrier(const std::pair<ui64, ui64>& key, const TActorContext& ctx) {
    const auto it = SchemaBarriers.find(key);
    if (it == SchemaBarriers.end()) {
        return;
    }

    if (it->second.Phase == ESchemaBarrierPhase::Altering) {
        StartSchemaChangeDstAlter(key, ctx);
    }
}

void TController::SendSchemaChangeResult(
        const TWorkerId& id,
        const NKikimrReplication::TSchemaChange& schema,
        ui64 offset,
        bool applied,
        bool completed,
        const TActorContext& ctx)
{
    const auto worker = Workers.find(id);
    if (worker == Workers.end() || !worker->second.HasSession()) {
        return;
    }

    auto event = MakeHolder<TEvService::TEvSchemaChangeResult>();
    id.Serialize(*event->Record.MutableWorker());
    event->Record.MutableSchema()->CopyFrom(schema);
    const auto barrier = SchemaBarriers.find({id.ReplicationId(), id.TargetId()});
    if (barrier != SchemaBarriers.end() && !barrier->second.IndexMetadataWorkers.contains(id)) {
        // Old workers compare serialized schemas, including unknown fields.
        event->Record.MutableSchema()->ClearIndexes();
    }

    event->Record.SetOffset(offset);

    auto& controller = *event->Record.MutableController();
    controller.SetTabletId(TabletID());
    controller.SetGeneration(Executor()->Generation());
    event->Record.SetApplied(applied);
    event->Record.SetCompleted(completed);

    ctx.Send(MakeReplicationServiceId(worker->second.GetSession()), event.Release());
}

bool TController::FailSchemaBarrier(
        TSchemaBarrier& barrier,
        const std::pair<ui64, ui64>& key,
        NIceDb::TNiceDb& db,
        TStringBuf error)
{
    barrier.Phase = ESchemaBarrierPhase::Error;
    db.Table<Schema::Targets>().Key(key.first, key.second).Update(
        NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(barrier.Phase)));

    auto replication = Find(key.first);
    auto* target = replication ? replication->FindTarget(key.second) : nullptr;
    if (!replication || replication->GetState() == TReplication::EState::Removing || !target) {
        return false;
    }

    target->SetDstState(TReplication::EDstState::Error);
    target->SetIssue(TString(error));
    replication->SetState(TReplication::EState::Error,
        TStringBuilder() << "Error in target #" << target->GetId() << ": " << target->GetIssue());
    db.Table<Schema::Replications>().Key(key.first).Update(
        NIceDb::TUpdate<Schema::Replications::State>(replication->GetState()),
        NIceDb::TUpdate<Schema::Replications::Issue>(replication->GetIssue()));
    db.Table<Schema::Targets>().Key(key.first, key.second).Update(
        NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
        NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue()));
    return true;
}

class TController::TTxSchemaChangeReport: public TTxBase {
    TEvService::TEvSchemaChangeReport::TPtr Event;
    TChecksumCleanup ChecksumCleanup;
    enum class EReporterReply {
        None,
        Release,
        Applied,
        Completed,
    };

    EReporterReply ReporterReply = EReporterReply::None;
    bool RestartAlter = false;
    bool RecheckHeartbeats = false;
    bool ProgressReplication = false;
    bool ProgressRemovedIndexes = false;
    TVector<TActorId> StoppedIndexActors;

    void ReplyToReporter(const NKikimrReplication::TEvSchemaChangeReport& record) {
        if (record.GetCompleted()) {
            ReporterReply = EReporterReply::Completed;
        } else if (record.GetApplied()) {
            ReporterReply = EReporterReply::Applied;
        } else {
            ReporterReply = EReporterReply::Release;
        }
    }

    static bool CanReplaceBarrier(const TSchemaBarrier& barrier, const NKikimrReplication::TSchemaChange& schema) {
        return barrier.IsDestinationSchemaReady()
            && CompareSchemaChanges(schema, barrier.Schema) == ESchemaChangeRelation::Newer
            && barrier.AreAllWorkersCompleted();
    }

    static bool HasExpectedOffset(const TSchemaBarrier& barrier, const TWorkerId& id, ui64 offset) {
        const auto it = barrier.WorkerOffsets.find(id);
        return it != barrier.WorkerOffsets.end() && it->second == offset;
    }

    static bool CanAcceptWorkerAck(const TSchemaBarrier& barrier, const TWorkerId& id, ESchemaChangeRelation relation) {
        return barrier.ExpectedWorkers.contains(id)
            && relation == ESchemaChangeRelation::Same
            && barrier.IsDestinationSchemaReady();
    }

    TSchemaBarrier* FindOrCreateBarrier(
            const TWorkerId& id,
            const NKikimrReplication::TSchemaChange& schema,
            const std::pair<ui64, ui64>& key,
            NIceDb::TNiceDb& db,
            const TActorContext& ctx)
    {
        if (!Self->CompleteWorkerSets.contains(key)) {
            YDB_LOG_NOTICE_CTX(ctx, "Schema report before complete worker set is ready",
                {"worker", id});
            return nullptr;
        }
        auto it = Self->SchemaBarriers.find(key);

        // Keep the last completed data-plane barrier for idempotent retries;
        // replace it only when every worker has finished and a newer schema
        // record is reported.
        if (it != Self->SchemaBarriers.end() && CanReplaceBarrier(it->second, schema)) {
            for (const auto& workerId : it->second.ExpectedWorkers) {
                db.Table<Schema::SchemaBarrierWorkers>()
                    .Key(workerId.ReplicationId(), workerId.TargetId(), workerId.WorkerId()).Delete();
            }
            db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(0),
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierChange>(TString()),
                NIceDb::TUpdate<Schema::Targets::DstAlterTxId>(0),
                NIceDb::TUpdate<Schema::Targets::IndexDropTxId>(0),
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierFlushTxIds>(TString()));
            Self->SchemaBarriers.erase(it);
            it = Self->SchemaBarriers.end();
        }

        if (it == Self->SchemaBarriers.end()) {
            if (!Self->IsReadingWorker(id)) {
                YDB_LOG_ERROR_CTX(ctx, "Cannot establish schema barrier membership",
                    {"worker", id});
                return nullptr;
            }

            TSchemaBarrier barrier;
            barrier.Schema.CopyFrom(schema);

            // Snapshot the complete current target membership before recording
            // the first report. It is persisted in this same transaction, so
            // recovery cannot observe a partially collected barrier.
            for (const auto& [workerId, _] : Self->Workers) {
                if (workerId.ReplicationId() != id.ReplicationId() || workerId.TargetId() != id.TargetId()) {
                    continue;
                }

                Self->AddReadingSchemaBarrierWorker(barrier, workerId, db);
            }

            if (barrier.ExpectedWorkers.empty() || !barrier.ExpectedWorkers.contains(id)) {
                YDB_LOG_ERROR_CTX(ctx, "Cannot establish schema barrier membership",
                    {"worker", id});
                return nullptr;
            }

            db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(barrier.Phase)),
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierChange>(barrier.Schema.SerializeAsString()),
                NIceDb::TUpdate<Schema::Targets::ObjectEvent>(TString()),
                NIceDb::TUpdate<Schema::Targets::AppliedChangefeeds>(0),
                NIceDb::TUpdate<Schema::Targets::DstAlterTxId>(0),
                NIceDb::TUpdate<Schema::Targets::IndexDropTxId>(0),
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierFlushTxIds>(TString())
            );

            it = Self->SchemaBarriers.emplace(key, std::move(barrier)).first;
        }

        return &it->second;
    }

    void HandleCompletedReport(
            const TWorkerId& id,
            ESchemaChangeRelation relation,
            TSchemaBarrier& barrier,
            const NKikimrReplication::TEvSchemaChangeReport& record,
            NIceDb::TNiceDb& db,
            const TActorContext& ctx)
    {
        // A delayed completion for an older, fully retired barrier is safe to
        // acknowledge because a newer barrier can only replace a completed one.
        if (relation == ESchemaChangeRelation::Older) {
            ReporterReply = EReporterReply::Completed;
            return;
        }

        if (!CanAcceptWorkerAck(barrier, id, relation)) {
            YDB_LOG_ERROR_CTX(ctx, "Invalid schema completion report",
                {"worker", id});
            return;
        }

        if (!barrier.AppliedWorkers.contains(id)) {
            YDB_LOG_ERROR_CTX(ctx, "Schema completion before apply acknowledgement",
                {"worker", id});
            return;
        }

        if (!HasExpectedOffset(barrier, id, record.GetOffset())) {
            YDB_LOG_ERROR_CTX(ctx, "Schema completion offset does not match barrier",
                {"worker", id});
            return;
        }

        if (barrier.CompletedWorkers.insert(id).second) {
            db.Table<Schema::SchemaBarrierWorkers>()
                .Key(id.ReplicationId(), id.TargetId(), id.WorkerId())
                .Update(NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Completed>(true));
        }

        ReporterReply = EReporterReply::Completed;
    }

    void HandleAppliedReport(
            const TWorkerId& id,
            ESchemaChangeRelation relation,
            TSchemaBarrier& barrier,
            const NKikimrReplication::TEvSchemaChangeReport& record,
            NIceDb::TNiceDb& db,
            const TActorContext& ctx)
    {
        if (relation == ESchemaChangeRelation::Older) {
            ReporterReply = EReporterReply::Completed;
            return;
        }

        if (!CanAcceptWorkerAck(barrier, id, relation)) {
            YDB_LOG_ERROR_CTX(ctx, "Invalid schema apply report",
                {"worker", id});
            return;
        }

        if (!HasExpectedOffset(barrier, id, record.GetOffset())) {
            YDB_LOG_ERROR_CTX(ctx, "Schema apply offset does not match barrier",
                {"worker", id});
            return;
        }

        if (barrier.AppliedWorkers.insert(id).second) {
            db.Table<Schema::SchemaBarrierWorkers>()
                .Key(id.ReplicationId(), id.TargetId(), id.WorkerId())
                .Update(NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Applied>(true));
        }

        ReporterReply = EReporterReply::Applied;
    }

    void RecordNewerSchemaAsHeartbeat(
            const TWorkerId& id,
            const NKikimrReplication::TSchemaChange& schema,
            NIceDb::TNiceDb& db)
    {
        const auto version = TRowVersion::FromProto(schema.GetVersion());
        auto workerIt = Self->Workers.find(id);
        Y_ABORT_UNLESS(workerIt != Self->Workers.end());
        auto& worker = workerIt->second;
        if (worker.HasHeartbeat() && worker.GetHeartbeat() >= version) {
            return;
        }

        if (worker.HasHeartbeat()) {
            auto previous = Self->WorkersByHeartbeat.find(worker.GetHeartbeat());
            if (previous != Self->WorkersByHeartbeat.end()) {
                previous->second.erase(id);
                if (previous->second.empty()) {
                    Self->WorkersByHeartbeat.erase(previous);
                }
            }
        }

        worker.SetHeartbeat(version);
        Self->WorkersWithHeartbeat.insert(id);
        Self->WorkersByHeartbeat[version].insert(id);
        db.Table<Schema::Workers>().Key(id.ReplicationId(), id.TargetId(), id.WorkerId()).Update(
            NIceDb::TUpdate<Schema::Workers::HeartbeatVersionStep>(version.Step),
            NIceDb::TUpdate<Schema::Workers::HeartbeatVersionTxId>(version.TxId));
    }

    void HandleEstablishedBarrierReport(
            const TWorkerId& id,
            ESchemaChangeRelation relation,
            TSchemaBarrier& barrier,
            const std::pair<ui64, ui64>& key,
            NIceDb::TNiceDb& db,
            const TActorContext& ctx)
    {
        switch (barrier.Phase) {
        case ESchemaBarrierPhase::Altering:
            if (relation != ESchemaChangeRelation::Same) {
                YDB_LOG_NOTICE_CTX(ctx, "Defer schema report until destination alter completes",
                    {"worker", id});
            }
            return;

        case ESchemaBarrierPhase::Verifying:
        case ESchemaBarrierPhase::Applied:
            if (relation == ESchemaChangeRelation::Same) {
                ReporterReply = EReporterReply::Release;
                return;
            }
            if (relation == ESchemaChangeRelation::Newer) {
                if (barrier.Phase == ESchemaBarrierPhase::Verifying) {
                    // A parked worker cannot emit a later heartbeat. Reaching
                    // the next schema record proves it crossed this barrier.
                    RecordNewerSchemaAsHeartbeat(id, Event->Get()->Record.GetSchema(), db);
                    RecheckHeartbeats = true;
                }
                YDB_LOG_NOTICE_CTX(ctx, "Defer newer schema report until active barrier completes",
                    {"worker", id});
                return;
            }

            YDB_LOG_ERROR_CTX(ctx, "Schema report conflicts with active barrier",
                {"worker", id});
            ProgressReplication = Self->FailSchemaBarrier(barrier, key, db, "Conflicting schema change reports");
            return;

        case ESchemaBarrierPhase::Error:
            if (relation != ESchemaChangeRelation::Same) {
                YDB_LOG_ERROR_CTX(ctx, "Schema report conflicts with active barrier",
                    {"worker", id});
            }
            return;

        case ESchemaBarrierPhase::Collecting:
            Y_ABORT("Unexpected collecting schema barrier");
        }
    }

    void RemoveDroppedIndexTargets(const std::pair<ui64, ui64>& key,
            const NKikimrReplication::TSchemaChange& schema, NIceDb::TNiceDb& db)
    {
        if (!schema.HasIndexes() || schema.ChangefeedIdsSize() || schema.HasTruncatedTableId() || schema.HasPreviousPrimaryKeySize() || schema.HasReplacedIndex()) {
            return;
        }

        auto replication = Self->Find(key.first);
        auto* table = replication ? replication->FindTarget(key.second) : nullptr;
        if (!table || table->GetKind() != TReplication::ETargetKind::Table) {
            return;
        }

        THashSet<TString> retained;
        for (const auto& index : schema.GetIndexes().GetItems()) {
            retained.insert(CanonizePath(ChildPath(SplitPath(table->GetSrcPath()), index.GetName())));
        }

        const auto tablePath = CanonizePath(table->GetSrcPath());
        for (auto* target : replication->GetTargets()) {
            const auto kind = target->GetKind();
            const auto state = target->GetDstState();
            if (kind != TReplication::ETargetKind::IndexTable || state == TReplication::EDstState::Removing) {
                continue;
            }

            const auto sourcePath = target->GetSrcIndexPath();
            const auto parentPath = CanonizePath(TString(ExtractParent(sourcePath)));
            if (parentPath != tablePath || retained.contains(sourcePath)) {
                continue;
            }

            Self->RetireIndexTarget(key.first, *target, db, StoppedIndexActors);
            ProgressRemovedIndexes = true;
            RecheckHeartbeats = true;
        }
    }

    void HandleCollectingReport(
            const TWorkerId& id,
            ESchemaChangeRelation relation,
            TSchemaBarrier& barrier,
            const std::pair<ui64, ui64>& key,
            const NKikimrReplication::TEvSchemaChangeReport& record,
            NIceDb::TNiceDb& db,
            const TActorContext& ctx)
    {
        if (!barrier.ExpectedWorkers.contains(id)) {
            YDB_LOG_ERROR_CTX(ctx, "Schema report from outside barrier membership",
                {"worker", id});
            return;
        }

        if (relation == ESchemaChangeRelation::Newer) {
            YDB_LOG_NOTICE_CTX(ctx, "Defer newer schema report until active barrier completes",
                {"worker", id});
            return;
        }

        if (relation != ESchemaChangeRelation::Same) {
            YDB_LOG_ERROR_CTX(ctx, "Conflicting schema reports",
                {"worker", id});
            ProgressReplication = Self->FailSchemaBarrier(barrier, key, db, "Conflicting schema change reports");
            return;
        }

        if (!barrier.Schema.HasIndexes() && record.GetSchema().HasIndexes()) {
            barrier.Schema.MutableIndexes()->CopyFrom(record.GetSchema().GetIndexes());
            db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierChange>(barrier.Schema.SerializeAsString())
            );
        }

        RemoveDroppedIndexTargets(key, barrier.Schema, db);

        if (barrier.ReportedWorkers.insert(id).second) {
            barrier.WorkerOffsets[id] = record.GetOffset();
            db.Table<Schema::SchemaBarrierWorkers>()
                .Key(id.ReplicationId(), id.TargetId(), id.WorkerId())
                .Update(
                    NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Reported>(true),
                    NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Applied>(false),
                    NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Completed>(false),
                    NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Offset>(record.GetOffset()));
            const auto replication = Self->Find(key.first);
            if (replication && replication->HasExactSchemaVersions()) {
                // Use the persisted report itself. Keep resolved timestamps
                // separate from the inclusive position of this CDC marker.
                RecheckHeartbeats = true;
            } else if (replication && IsGlobalConsistency(*replication) && barrier.Schema.ChangefeedIdsSize()) {
                RecordNewerSchemaAsHeartbeat(id, barrier.Schema, db);
                RecheckHeartbeats = true;
            }
        }

        Self->AdvanceCollectingSchemaBarrier(key, barrier, db, ctx);
    }

    void HandleObservedReport(
            const TWorkerId& id,
            ESchemaChangeRelation relation,
            TSchemaBarrier& barrier,
            const std::pair<ui64, ui64>& key,
            const NKikimrReplication::TEvSchemaChangeReport& record,
            NIceDb::TNiceDb& db,
            const TActorContext& ctx)
    {
        if (barrier.Phase == ESchemaBarrierPhase::Collecting) {
            HandleCollectingReport(id, relation, barrier, key, record, db, ctx);
        } else {
            HandleEstablishedBarrierReport(id, relation, barrier, key, db, ctx);
        }
    }

    void HandleBarrierReport(
            const TWorkerId& id,
            TSchemaBarrier& barrier,
            const std::pair<ui64, ui64>& key,
            const NKikimrReplication::TEvSchemaChangeReport& record,
            NIceDb::TNiceDb& db,
            const TActorContext& ctx)
    {
        const auto& schema = record.GetSchema();
        const auto relation = CompareSchemaChanges(schema, barrier.Schema);
        if (relation == ESchemaChangeRelation::Same && barrier.ExpectedWorkers.contains(id)) {
            if (schema.HasIndexes()) {
                barrier.IndexMetadataWorkers.insert(id);
            } else {
                barrier.IndexMetadataWorkers.erase(id);
            }

            db.Table<Schema::SchemaBarrierWorkers>()
                .Key(id.ReplicationId(), id.TargetId(), id.WorkerId()).Update(
                    NIceDb::TUpdate<Schema::SchemaBarrierWorkers::IndexMetadata>(schema.HasIndexes()));

            const auto phase = barrier.Phase;
            const bool pastCollection = phase != ESchemaBarrierPhase::Collecting && phase != ESchemaBarrierPhase::Error;
            const bool missingIndexes = !barrier.Schema.HasIndexes() && schema.HasIndexes();
            if (pastCollection && missingIndexes) {
                // A barrier written by an older controller may already have
                // left collection without the index snapshot. Reconcile it
                // before accepting another report or releasing its workers.
                barrier.Schema.MutableIndexes()->CopyFrom(schema.GetIndexes());
                db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                    NIceDb::TUpdate<Schema::Targets::SchemaBarrierChange>(barrier.Schema.SerializeAsString())
                );
                RemoveDroppedIndexTargets(key, barrier.Schema, db);
                const bool oldAlterMayBeActive = barrier.Phase == ESchemaBarrierPhase::Altering;
                barrier.Phase = ESchemaBarrierPhase::Altering;
                // Workers may have advanced their durable topic offsets.
                // Their apply and completion acknowledgements cannot be
                // replayed from the original schema record.
                // An active alter may already own a DDL transaction; keep
                // its id so the replacement waits for its completion.
                if (!oldAlterMayBeActive) {
                    barrier.DstAlterTxId = 0;
                }

                db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                    NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(barrier.Phase)),
                    NIceDb::TUpdate<Schema::Targets::DstAlterTxId>(barrier.DstAlterTxId)
                );
                RestartAlter = true;
            }
        }

        const auto stage = GetSchemaReportStage(record);
        if (RestartAlter && stage != ESchemaReportStage::Observed) {
            return;
        }

        switch (stage) {
        case ESchemaReportStage::Completed:
            HandleCompletedReport(id, relation, barrier, record, db, ctx);
            break;
        case ESchemaReportStage::Applied:
            HandleAppliedReport(id, relation, barrier, record, db, ctx);
            break;
        case ESchemaReportStage::Observed:
            HandleObservedReport(id, relation, barrier, key, record, db, ctx);
            break;
        }
    }

    TSchemaBarrier* FindChecksumBarrier(const std::pair<ui64, ui64>& key, TRowVersion version) {
        auto* barrier = Self->SchemaBarriers.FindPtr(key);
        if (barrier && barrier->Schema.HasChecksumCheckpoint() && TRowVersion::FromProto(barrier->Schema.GetVersion()) == version) {
            return barrier;
        }
        return nullptr;
    }

    void HandleChecksumResultReport(
            const std::pair<ui64, ui64>& key,
            const NKikimrReplication::TEvSchemaChangeReport& record,
            NIceDb::TNiceDb& db,
            TInstant now)
    {
        ReplyToReporter(record);
        Self->ObserveChecksumResult(key, record.GetSchema(), db, now, ChecksumCleanup);
    }

    void HandleChecksumCheckpointReport(
            const TWorkerId& id,
            const std::pair<ui64, ui64>& key,
            const NKikimrReplication::TEvSchemaChangeReport& record,
            NIceDb::TNiceDb& db,
            const TActorContext& ctx)
    {
        const auto& schema = record.GetSchema();
        const auto* check = Self->FindOrCreateReplicaCheck(key, schema, db, ctx.Now());
        if (check && check->IsRunning()) {
            if (auto* barrier = FindOrCreateBarrier(id, schema, key, db, ctx)) {
                HandleBarrierReport(id, *barrier, key, record, db, ctx);
            }
            return;
        }
        if (auto* barrier = FindChecksumBarrier(key, TRowVersion::FromProto(schema.GetVersion()))) {
            HandleBarrierReport(id, *barrier, key, record, db, ctx);
            return;
        }
        ReplyToReporter(record);
    }

public:
    TTxSchemaChangeReport(TController* self, TEvService::TEvSchemaChangeReport::TPtr& ev)
        : TTxBase("TxSchemaChangeReport", self)
        , Event(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_SCHEMA_CHANGE_REPORT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);

        const auto& record = Event->Get()->Record;
        const auto id = TWorkerId::Parse(record.GetWorker());
        const auto& schema = record.GetSchema();
        if (!IsValidSchemaChange(schema)) {
            YDB_LOG_ERROR_CTX(ctx, "Malformed schema change report",
                {"worker", id});
            return true;
        }

        const auto key = std::make_pair(id.ReplicationId(), id.TargetId());
        auto replication = Self->Find(key.first);
        if (!replication || !replication->FindTarget(key.second)) {
            YDB_LOG_NOTICE_CTX(ctx, "Schema report for unknown replication target",
                {"worker", id});
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        if (replication->DrainsGlobalWrites()) {
            if (!Self->DeferredAlters.contains(key.first)) {
                return true;
            }
            if (schema.GetVersion().GetStep() >= replication->GetDoneDrainStep()) {
                if (GetSchemaReportStage(record) == ESchemaReportStage::Observed && Self->Workers.contains(id)
                    && Self->IsReadingWorker(id) && Self->IsHeartbeatParticipant(id))
                {
                    RecordNewerSchemaAsHeartbeat(id, schema, db);
                    RecheckHeartbeats = true;
                }
                return true;
            }
        }
        if (schema.HasChecksumResult()) {
            HandleChecksumResultReport(key, record, db, ctx.Now());
            return true;
        }
        if (schema.HasChecksumCheckpoint()) {
            HandleChecksumCheckpointReport(id, key, record, db, ctx);
            return true;
        }
        if (schema.HasTruncatedTableId() && StopsRowCatalog(*replication)) {
            // A report already in flight must not recreate the cancelled barrier.
            // Later phases still need their outstanding worker acknowledgements.
            const auto* barrier = Self->SchemaBarriers.FindPtr(key);
            if (!barrier || !IsSameSchemaChange(schema, barrier->Schema)) {
                return true;
            }
        }
        if (auto* barrier = FindOrCreateBarrier(id, schema, key, db, ctx)) {
            if ((barrier->IsWaitingForChangefeed() || (replication->HasExactSchemaVersions() && barrier->NeedsMissingObjectEvent()))
                && AnyOf(replication->GetTargets(), [](const auto* target) {
                    return target->GetKind() == TReplication::ETargetKind::SchemeObjectEvents
                        && target->GetDstState() == TReplication::EDstState::Error;
                }))
            {
                ProgressReplication = Self->FailSchemaBarrier(*barrier, key, db,
                    "Cannot apply table change after scheme object events target failed");
                return true;
            }
            HandleBarrierReport(id, *barrier, key, record, db, ctx);
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        for (const auto& actor : StoppedIndexActors) {
            ctx.Send(actor, new TEvents::TEvPoison());
        }
        if (ProgressReplication) {
            const auto id = TWorkerId::Parse(Event->Get()->Record.GetWorker());
            if (auto replication = Self->Find(id.ReplicationId())) {
                replication->Progress(ctx);
            }
            Self->MaybeResumeDeferredAlter(id.ReplicationId(), ctx);
            return;
        }

        const auto& record = Event->Get()->Record;
        const auto id = TWorkerId::Parse(record.GetWorker());
        if (RestartAlter) {
            Self->StopSchemaChangeDstAlter({id.ReplicationId(), id.TargetId()}, ctx);
        }

        if (ProgressRemovedIndexes) {
            if (auto replication = Self->Find(id.ReplicationId())) {
                replication->Progress(ctx);
            }
        }

        if (ReporterReply != EReporterReply::None) {
            const bool applied = ReporterReply == EReporterReply::Applied
                || ReporterReply == EReporterReply::Completed;
            const bool completed = ReporterReply == EReporterReply::Completed;
            Self->SendSchemaChangeResult(id, record.GetSchema(), record.GetOffset(), applied, completed, ctx);
        }

        ChecksumCleanup.Complete(*Self, ctx);
        Self->ProgressChecksumsAndAlters(ctx);
        if (ReporterReply == EReporterReply::Release) {
            return;
        }

        Self->RunTxIndexBuild(ctx);

        if (RecheckHeartbeats) {
            Self->RunTxHeartbeat(ctx);
        }
    }
};

void TController::StartSchemaChangeDstAlter(const std::pair<ui64, ui64>& key, const TActorContext& ctx) {
    if (ReplicationsWithSourceOffsetMismatch.contains(key.first) || SchemaChangeDstAlterers.contains(key)) {
        return;
    }

    const auto id = TWorkerId(key.first, key.second, 0);
    auto* target = FindTarget(id);
    auto replication = Find(key.first);
    auto it = SchemaBarriers.find(key);
    if (!target || !replication || it == SchemaBarriers.end() || it->second.WaitingForIndexEvent) {
        return;
    }

    if (replication->GetState() == TReplication::EState::Removing) {
        return;
    }

    // A DROP INDEX can retire its worker immediately, but the physical table
    // must still exist if CommitWrites is retried against the captured paths.
    if (CatalogCommit.HasWriteTxId() && it->second.Schema.HasIndexes() && !it->second.DstAlterTxId) {
        return;
    }

    if (it->second.BootstrapTableId) {
        target = replication->FindTarget(it->second.BootstrapTableId);
        if (!target || target->GetDstState() != TReplication::EDstState::Ready
            || HasChecksumReads({key.first, it->second.BootstrapTableId}))
        {
            return;
        }
    }

    if (it->second.Schema.HasChecksumCheckpoint()) {
        StartChecksumSnapshot(
            key, TRowVersion::FromProto(it->second.Schema.GetVersion()), replication->GetDatabase(), target->GetDstPath(), ctx);
        return;
    }

    if (HasChecksumReads(key)) {
        return;
    }

    bool requireEvent = false;
    TString eventIssue;
    THashMap<TString, ui64> sequencePathIds;
    for (const auto* candidate : replication->GetTargets()) {
        if (candidate->GetKind() == TReplication::ETargetKind::SchemeObjectEvents) {
            requireEvent = true;
            if (const auto& event = it->second.ObjectEvent; event && event->HasColumnConstraintsChanged()) {
                const TWorkerId eventsWorker(key.first, candidate->GetId(), 0);
                for (const auto& column : event->GetColumnConstraintsChanged().GetColumns()) {
                    if (!column.HasDefaultFromSequence()) {
                        continue;
                    }
                    const auto& src = column.GetSequencePathId();
                    const auto mapped = src.GetOwnerId() == event->GetProducerId() && src.GetLocalId()
                        ? SchemeObjectEventDispatcher.FindPath(eventsWorker, src.GetOwnerId(), src.GetLocalId()) : 0;
                    const auto [pos, inserted] = sequencePathIds.emplace(column.GetDefaultFromSequence(), mapped);
                    if (!inserted && pos->second != mapped) {
                        pos->second = 0;
                    }
                }
            }
            if (candidate->GetDstState() == TReplication::EDstState::Error) {
                eventIssue = TStringBuilder() << "Cannot receive the required schema event: " << candidate->GetIssue();
            }
            break;
        }
    }

    const bool global = IsGlobalConsistency(*replication);
    const auto& barrier = it->second;
    const bool exact = replication->HasExactSchemaVersions();
    if (exact && barrier.IsPendingTableDdl() && !barrier.DstAlterTxId
        && (CommittedVersions.Value(key.first, TRowVersion::Min()) < barrier.ExclusiveEnd()
            || !CanCloseSchemaCut(*replication, barrier.ExclusiveEnd())))
    {
        return;
    }
    if (barrier.Schema.HasReplacedIndex() && !barrier.DstAlterTxId) {
        const auto src = CanonizePath(ChildPath(SplitPath(target->GetSrcPath()), barrier.Schema.GetReplacedIndex()));
        if (AnyOf(replication->GetTargets(), [&](const auto* member) {
            return member->GetKind() == TReplication::ETargetKind::IndexTable
                && member->GetSrcIndexPath() == src;
        })) {
            return;
        }
    }
    const bool feed = requireEvent && barrier.Schema.ChangefeedIdsSize();
    ui64 feedPathId = 0;
    bool pendingScanWrites = false;
    if (feed) {
        if (!barrier.ObjectEvent || !barrier.ObjectReporter) {
            return;
        }
        const auto& event = *barrier.ObjectEvent;
        if (global && !exact && HasUncommittedWriteTxBeforeSchemaChange(barrier)) {
            const auto next = GlobalWriteTxs.GetWriteTxToCommit();
            if (AllWritersAtChangefeedBarrier(barrier)
                || (next && next->Version <= TRowVersion::FromProto(barrier.Schema.GetVersion())))
            {
                RunTxHeartbeat(ctx);
                return;
            }
            pendingScanWrites = event.HasChangefeedCreated() && event.GetChangefeedCreated().GetInitialScan();
        }
        feedPathId = SchemeObjectEventDispatcher.FindPath(barrier.ObjectReporter->first, event.GetProducerId(),
            event.GetEntity().GetPath().GetPathId().GetLocalId());
    }
    const TSchemaChangeDstAlterSettings settings{
        .TxId = it->second.DstAlterTxId,
        .IndexDropTxId = it->second.IndexDropTxId,
        .StopBeforeTableChange = feed ? pendingScanWrites : global && !exact
            && !GlobalWriteTxs.GetAssignedTxIds().empty() && it->second.WriteTxIdsBeforeSchemaChange.empty(),
        .GlobalConsistency = global,
        .RequireIndexEvent = requireEvent,
        .IndexEventIssue = std::move(eventIssue),
        .IndexEvent = feed ? nullptr : barrier.ObjectEvent,
        .ChangefeedEvent = feed ? barrier.ObjectEvent : nullptr,
        .ChangefeedPathId = feedPathId,
        .SequencePathIds = std::move(sequencePathIds),
        .ReplicationPathId = replication->GetPathId(),
        .Database = replication->GetDatabase(),
        .DstPath = target->GetDstPath(),
    };
    const auto actorId = ctx.Register(CreateSchemaChangeDstAlterer(ctx.SelfID, replication->GetSchemeShardId(),
        key.first, key.second, target->GetKind(), target->GetDstPathId(), it->second.Schema, settings));
    SchemaChangeDstAlterers.emplace(key, actorId);
}

void TController::StopSchemaChangeDstAlter(const std::pair<ui64, ui64>& key, const TActorContext& ctx) {
    const auto it = SchemaChangeDstAlterers.find(key);
    if (it == SchemaChangeDstAlterers.end()) {
        return;
    }

    ctx.Send(it->second, new TEvents::TEvPoison());
    SchemaChangeDstAlterers.erase(it);
}

class TController::TTxSchemaChangeDstAlterTxId: public TTxBase {
    TEvPrivate::TEvSchemaChangeDstAlterTxId::TPtr Event;
    ui64 TxId = 0;

public:
    TTxSchemaChangeDstAlterTxId(TController* self, TEvPrivate::TEvSchemaChangeDstAlterTxId::TPtr& ev)
        : TTxBase("TxSchemaChangeDstAlterTxId", self)
        , Event(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_SCHEMA_CHANGE_REPORT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto key = std::make_pair(Event->Get()->ReplicationId, Event->Get()->TargetId);
        auto it = Self->SchemaBarriers.find(key);
        auto alterer = Self->SchemaChangeDstAlterers.find(key);
        if (alterer == Self->SchemaChangeDstAlterers.end() || alterer->second != Event->Sender) {
            return true;
        }

        if (it == Self->SchemaBarriers.end() || it->second.Phase != ESchemaBarrierPhase::Altering) {
            return true;
        }

        auto& barrier = it->second;
        if (Event->Get()->IndexDrop && (!barrier.Schema.HasReplacedIndex() || barrier.DstAlterTxId)) {
            return true;
        }
        auto& saved = Event->Get()->IndexDrop ? barrier.IndexDropTxId : barrier.DstAlterTxId;
        TxId = saved;
        if (!TxId) {
            TxId = Event->Get()->TxId;
            saved = TxId;
            NIceDb::TNiceDb db(txc.DB);
            db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(it->second.Phase)),
                NIceDb::TUpdate<Schema::Targets::DstAlterTxId>(barrier.DstAlterTxId),
                NIceDb::TUpdate<Schema::Targets::IndexDropTxId>(barrier.IndexDropTxId));
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (TxId) {
            ctx.Send(Event->Sender, new TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved(TxId));
        }
    }
};

void TController::RunTxSchemaChangeDstAlterTxId(TEvPrivate::TEvSchemaChangeDstAlterTxId::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSchemaChangeDstAlterTxId(this, ev), ctx);
}

void TController::CancelCollectingTruncates(NIceDb::TNiceDb& db, const TReplication& replication) {
    if (!StopsRowCatalog(replication)) {
        return;
    }

    // MOVE can retire the missing partition before PAUSE or forced DONE stops
    // catalog walks. Collecting has neither issued a destination transaction nor
    // acknowledged either input. STANDBY will read the same markers again.
    TVector<ui64> targets;
    for (const auto& [key, barrier] : SchemaBarriers) {
        if (key.first == replication.GetId() && barrier.Phase == ESchemaBarrierPhase::Collecting
            && barrier.Schema.HasTruncatedTableId() && !barrier.DstAlterTxId)
        {
            targets.push_back(key.second);
        }
    }
    for (const auto tid : targets) {
        EraseSchemaBarrier(db, {replication.GetId(), tid});
    }
}

void TController::EraseSchemaBarrier(NIceDb::TNiceDb& db, const std::pair<ui64, ui64>& key) {
    const auto it = SchemaBarriers.find(key);
    if (it == SchemaBarriers.end()) {
        return;
    }

    for (const auto& workerId : it->second.ExpectedWorkers) {
        db.Table<Schema::SchemaBarrierWorkers>()
            .Key(workerId.ReplicationId(), workerId.TargetId(), workerId.WorkerId()).Delete();
    }
    db.Table<Schema::Targets>().Key(key.first, key.second).Update(
        NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(0),
        NIceDb::TUpdate<Schema::Targets::SchemaBarrierChange>(TString()),
        NIceDb::TUpdate<Schema::Targets::ObjectEvent>(TString()),
        NIceDb::TUpdate<Schema::Targets::DstAlterTxId>(0),
        NIceDb::TUpdate<Schema::Targets::IndexDropTxId>(0),
        NIceDb::TUpdate<Schema::Targets::SchemaBarrierFlushTxIds>(TString()));
    if (const auto alterer = SchemaChangeDstAlterers.find(key); alterer != SchemaChangeDstAlterers.end()) {
        Send(alterer->second, new TEvents::TEvPoison());
        SchemaChangeDstAlterers.erase(alterer);
    }
    SchemaBarriers.erase(it);
}

void TController::RunTxSchemaChangeReport(TEvService::TEvSchemaChangeReport::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSchemaChangeReport(this, ev), ctx);
}

class TController::TTxSchemaChangeWorkerDataEnd: public TTxBase {
    const TWorkerId Id;
    bool Collected = false;

public:
    TTxSchemaChangeWorkerDataEnd(TController* self, const TWorkerId& id)
        : TTxBase("TxSchemaChangeWorkerDataEnd", self)
        , Id(id)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_SCHEMA_CHANGE_REPORT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        const auto key = std::make_pair(Id.ReplicationId(), Id.TargetId());
        auto it = Self->SchemaBarriers.find(key);
        if (it == Self->SchemaBarriers.end() || it->second.Phase != ESchemaBarrierPhase::Collecting) {
            return true;
        }

        auto& barrier = it->second;
        if (!barrier.ExpectedWorkers.contains(Id) || barrier.ReportedWorkers.contains(Id)) {
            return true;
        }

        YDB_LOG_NOTICE_CTX(ctx, "Replace ended worker with its children in schema barrier",
            {"worker", Id});
        NIceDb::TNiceDb db(txc.DB);
        Self->AddReadingSchemaBarrierWorker(barrier, Id, db);
        Collected = Self->EraseSchemaBarrierWorker(Id, db, ctx);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Collected) {
            Self->StartCollectedSchemaBarrier(std::make_pair(Id.ReplicationId(), Id.TargetId()), ctx);
        }
    }
};

void TController::RunTxSchemaChangeWorkerDataEnd(const TWorkerId& id, const TActorContext& ctx) {
    const auto barrier = SchemaBarriers.find(std::make_pair(id.ReplicationId(), id.TargetId()));
    if (barrier == SchemaBarriers.end() || barrier->second.Phase != ESchemaBarrierPhase::Collecting) {
        return;
    }

    Execute(new TTxSchemaChangeWorkerDataEnd(this, id), ctx);
}

void TController::TSchemaBarrierRelease::Prepare(
    const std::pair<ui64, ui64>& key, TSchemaBarrier& barrier, ESchemaBarrierPhase phase, NIceDb::TNiceDb& db) {
    barrier.Phase = phase;
    db.Table<Schema::Targets>().Key(key.first, key.second).Update(NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(phase)));
    Change = barrier.Schema;
    for (const auto& worker : barrier.ExpectedWorkers) {
        Workers.emplace_back(worker, barrier.WorkerOffsets.at(worker));
    }
}

void TController::TSchemaBarrierRelease::Send(TController& controller, const TActorContext& ctx) const {
    for (const auto& [worker, offset] : Workers) {
        controller.SendSchemaChangeResult(worker, Change, offset, false, false, ctx);
    }
}

class TController::TTxSchemaChangeDstAlterResult : public TTxBase {
    TEvPrivate::TEvSchemaChangeDstAlterResult::TPtr Event;
    TSchemaBarrierRelease Release;
    std::optional<std::pair<TWorkerId, ui64>> ObjectReporter;
    bool RestartAlter = false;
    bool Failed = false;

    bool ResetsHeartbeats() const {
        const auto replication = Self->Find(Event->Get()->ReplicationId);
        return Event->Get()->IsSuccess() && !Event->Get()->StoppedBeforeTableChange
            && replication && IsGlobalConsistency(*replication);
    }

public:
    TTxSchemaChangeDstAlterResult(TController* self, TEvPrivate::TEvSchemaChangeDstAlterResult::TPtr& ev)
        : TTxBase("TxSchemaChangeDstAlterResult", self)
        , Event(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_SCHEMA_CHANGE_REPORT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto key = std::make_pair(Event->Get()->ReplicationId, Event->Get()->TargetId);
        auto it = Self->SchemaBarriers.find(key);
        if (it == Self->SchemaBarriers.end()) {
            return true;
        }

        const auto alterer = Self->SchemaChangeDstAlterers.find(key);
        if (alterer == Self->SchemaChangeDstAlterers.end() || alterer->second != Event->Sender) {
            return true;
        }

        if (it->second.Phase != ESchemaBarrierPhase::Altering || it->second.DstAlterTxId != Event->Get()->DstAlterTxId) {
            return true;
        }

        if (Event->Get()->WaitingForIndexEvent) {
            it->second.WaitingForIndexEvent = !it->second.ObjectEvent;
            RestartAlter = !it->second.WaitingForIndexEvent;
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        THashSet<TWorkerId> removedWorkerRows;
        if (!it->second.BootstrapTableId && ResetsHeartbeats()) {
            bool ready = true;
            for (const auto& id : Self->RemoveQueue) {
                auto row = db.Table<Schema::Workers>().Key(id.ReplicationId(), id.TargetId(), id.WorkerId()).Select();
                if (!row.IsReady()) {
                    ready = false;
                } else if (!row.IsValid()) {
                    removedWorkerRows.insert(id);
                }
            }
            if (!ready) {
                return false;
            }
        }

        if (!Event->Get()->IsSuccess()) {
            Failed = Self->FailSchemaBarrier(it->second, key, db, TStringBuilder() << "Schema change error: " << Event->Get()->Error);
            return true;
        }

        if (Event->Get()->StoppedBeforeTableChange) {
            auto& barrier = it->second;
            NKikimrReplicationController::TSchemaBarrierFlushTxIds writeTxIdsBeforeSchemaChange;
            for (const auto& [_, writeTxId] : Self->GlobalWriteTxs.GetAssignedTxIds()) {
                barrier.WriteTxIdsBeforeSchemaChange.push_back(writeTxId);
                writeTxIdsBeforeSchemaChange.AddWriteTxIds(writeTxId);
            }
            db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierFlushTxIds>(writeTxIdsBeforeSchemaChange.SerializeAsString()));
            RestartAlter = true;
            return true;
        }

        auto replication = Self->Find(key.first);
        if (replication && IsSchemaSync(replication->GetConfig())
            && it->second.Schema.HasIndexes() && !it->second.Schema.GetColumnConstraintsChanged()
            && !it->second.Schema.ChangefeedIdsSize() && !it->second.Schema.HasTruncatedTableId()
            && !it->second.Schema.HasPreviousPrimaryKeySize())
        {
            auto* base = replication->FindTarget(key.second);
            auto* object = base && base->GetKind() == TReplication::ETargetKind::Table
                ? Self->FindSchemaObject(*replication, *base) : nullptr;
            if (object && SetNotReplicatedIndexes(*object, Event->Get()->NotReplicatedIndexes)) {
                PersistSchemaObject(db, key.first, *object);
            }
        }

        if (replication && it->second.Schema.HasIndexes() && it->second.DstAlterTxId && Event->Get()->DstIndexPathId) {
            auto* base = replication->FindTarget(key.second);
            if (base && base->GetKind() == TReplication::ETargetKind::Table) {
                for (const auto& index : it->second.Schema.GetIndexes().GetItems()) {
                    auto type = NKikimrSchemeOp::EIndexTypeGlobal;
                    if (const auto& change = it->second.ObjectEvent) {
                        if (!change->HasIndexCreated() || change->GetIndexCreated().GetDefinition().GetName() != index.GetName()) {
                            continue;
                        }
                        type = change->GetIndexCreated().GetDefinition().GetType();
                        if (!NTableIndex::HasReplicatedImplTables(type)) {
                            continue;
                        }
                    } else if (index.GetType() != "GlobalSync") {
                        continue;
                    }
                    const auto src = CanonizePath(ChildPath(SplitPath(base->GetSrcPath()), index.GetName()));
                    if (AnyOf(replication->GetTargets(), [&](const auto* target) {
                        return target->GetKind() == TReplication::ETargetKind::IndexTable
                            && target->GetDstState() != TReplication::EDstState::Removing
                            && target->GetSrcIndexPath() == src;
                    })) {
                        continue;
                    }

                    const auto dst = CanonizePath(ChildPath(SplitPath(base->GetDstPath()), index.GetName()));
                    const TVector<TString> columns(index.GetIndexColumns().begin(), index.GetIndexColumns().end());
                    TVector<TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry> targets;
                    AppendIndexTargets(targets, src, dst, type, columns);
                    for (const auto& entry : targets) {
                        const auto tid = Self->PersistNewTarget(db, *replication, entry);
                        replication->FindTarget(tid)->SetIndexBuild(true);
                        auto& build = Self->IndexBuilds[{key.first, tid}];
                        build.SetPhase(NKikimrReplication::TIndexBuildState::FILLING);
                        build.SetSnapshotTxId(it->second.DstAlterTxId);
                        build.SetDstIndexPathId(Event->Get()->DstIndexPathId);
                        Self->SaveIndexBuild(db, {key.first, tid}, build);
                    }
                }
                db.Table<Schema::Replications>().Key(key.first).Update(
                    NIceDb::TUpdate<Schema::Replications::NextTargetId>(replication->GetNextTargetId())
                );
            }
        }

        auto& barrier = it->second;
        if (barrier.Schema.HasReplacedIndex()) {
            const auto pending = Self->PendingIndexReplacements.find(key);
            if (pending != Self->PendingIndexReplacements.end()
                && pending->second == TRowVersion::FromProto(barrier.Schema.GetVersion()))
            {
                Self->PendingIndexReplacements.erase(pending);
                db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                    NIceDb::TUpdate<Schema::Targets::IndexRetirementStep>(0),
                    NIceDb::TUpdate<Schema::Targets::IndexRetirementTxId>(0));
            }
        }
        if (barrier.ObjectEvent) {
            ObjectReporter = std::exchange(barrier.ObjectReporter, std::nullopt);
            ui64 targetId = ObjectReporter ? ObjectReporter->first.TargetId() : 0;
            if (!targetId && replication) {
                for (const auto* target : replication->GetTargets()) {
                    if (target->GetKind() == TReplication::ETargetKind::SchemeObjectEvents) {
                        targetId = target->GetId();
                        break;
                    }
                }
            }
            if (targetId) {
                Self->SchemeObjectEventDispatcher.PersistApplied(db, key.first, targetId,
                    barrier.ObjectEvent->GetProducerId(), barrier.ObjectEvent->GetSeqNo());
            }
            if (barrier.Schema.ChangefeedIdsSize() && ObjectReporter) {
                const auto& worker = ObjectReporter->first;
                const auto& change = *barrier.ObjectEvent;
                Self->SchemeObjectEventDispatcher.SavePath(db, worker, change.GetProducerId(),
                    change.GetEntity().GetPath().GetPathId().GetLocalId(), Event->Get()->DstChangefeedPathId);
                if (++barrier.AppliedChangefeeds < barrier.Schema.ChangefeedIdsSize()) {
                    barrier.ObjectEvent.reset();
                    barrier.DstAlterTxId = 0;
                    db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                        NIceDb::TUpdate<Schema::Targets::AppliedChangefeeds>(barrier.AppliedChangefeeds),
                        NIceDb::TUpdate<Schema::Targets::ObjectEvent>(TString()),
                        NIceDb::TUpdate<Schema::Targets::DstAlterTxId>(0));
                    return true;
                }
            }
        }
        if (barrier.BootstrapTableId) {
            db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                NIceDb::TUpdate<Schema::Targets::BootstrapTableId>(0),
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(0),
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierChange>(TString()),
                NIceDb::TUpdate<Schema::Targets::ObjectEvent>(TString()),
                NIceDb::TUpdate<Schema::Targets::DstAlterTxId>(0));
            Self->SchemaBarriers.erase(it);
            return true;
        }
        const bool awaitPostSchemaHeartbeats = replication && IsGlobalConsistency(*replication);
        Release.Prepare(key, it->second, awaitPostSchemaHeartbeats ? ESchemaBarrierPhase::Verifying : ESchemaBarrierPhase::Applied, db);

        if (awaitPostSchemaHeartbeats) {
            // Require a quorum strictly newer than the schema DDL. Persisting
            // the reset prevents recovery from accepting the old quorum.
            Self->WorkersWithHeartbeat.clear();
            Self->WorkersByHeartbeat.clear();
            for (auto& [workerId, worker] : Self->Workers) {
                const auto* parked = Self->SchemaBarriers.FindPtr(std::make_pair(workerId.ReplicationId(), workerId.TargetId()));
                if (parked && (replication->HasExactSchemaVersions() ? parked->IsPendingTableDdl() : parked->IsWaitingForChangefeed())
                    && parked->ReportedWorkers.contains(workerId)
                    && !removedWorkerRows.contains(workerId)
                    && worker.HasHeartbeat() && worker.GetHeartbeat() > TRowVersion::FromProto(barrier.Schema.GetVersion()))
                {
                    Self->WorkersWithHeartbeat.insert(workerId);
                    Self->WorkersByHeartbeat[worker.GetHeartbeat()].insert(workerId);
                    continue;
                }
                worker.ClearHeartbeat();
                if (removedWorkerRows.contains(workerId)) {
                    continue;
                }
                db.Table<Schema::Workers>()
                    .Key(workerId.ReplicationId(), workerId.TargetId(), workerId.WorkerId())
                    .Update(
                        NIceDb::TUpdate<Schema::Workers::HeartbeatVersionStep>(0),
                        NIceDb::TUpdate<Schema::Workers::HeartbeatVersionTxId>(0));
            }
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        const auto key = std::make_pair(Event->Get()->ReplicationId, Event->Get()->TargetId);
        const auto alterer = Self->SchemaChangeDstAlterers.find(key);
        if (alterer != Self->SchemaChangeDstAlterers.end() && alterer->second == Event->Sender) {
            Self->SchemaChangeDstAlterers.erase(alterer);
        }

        if (RestartAlter) {
            Self->StartSchemaChangeDstAlter(key, ctx);
            return;
        }

        if (Event->Get()->WaitingForIndexEvent) {
            return;
        }

        if (Failed) {
            if (auto replication = Self->Find(Event->Get()->ReplicationId)) {
                replication->Progress(ctx);
            }
        }

        if (auto replication = Self->Find(key.first)) {
            replication->Progress(ctx);
        }

        Release.Send(*Self, ctx);
        if (ObjectReporter) {
            Self->SendSchemeObjectEventResult(ObjectReporter->first, ObjectReporter->second, ctx);
        }

        Self->ProgressChecksumsAndAlters(ctx);
        Self->RunTxIndexBuild(ctx);

        Self->RunTxHeartbeat(ctx);
    }
};

void TController::RunTxSchemaChangeDstAlterResult(TEvPrivate::TEvSchemaChangeDstAlterResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSchemaChangeDstAlterResult(this, ev), ctx);
}

} // NKikimr::NReplication::NController
