#include "controller_impl.h"

#include <yql/essentials/public/issue/yql_issue_message.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

bool AllTablesHaveCompleteWorkerSets(const TReplication& replication,
        const THashSet<std::pair<ui64, ui64>>& completeWorkerSets)
{
    for (const auto* target : replication.GetTargets()) {
        if (target->GetDstState() == TReplication::EDstState::Removing) {
            continue;
        }
        if (target->IsIndexBuild()) {
            continue;
        }
        if (target->GetKind() == TReplication::ETargetKind::SchemeObjectEvents) {
            continue;
        }
        if (!completeWorkerSets.contains(std::make_pair(replication.GetId(), target->GetId()))) {
            return false;
        }
    }

    return true;
}

} // anonymous namespace

THolder<TEvTxUserProxy::TEvProposeTransaction> MakeCommitProposal(ui64 writeTxId, const TVector<TString>& tables) {
    auto ev = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
    auto& tx = *ev->Record.MutableTransaction()->MutableCommitWrites();

    tx.SetWriteTxId(writeTxId);
    for (const auto& path : tables) {
        tx.AddTables()->SetTablePath(path);
    }

    return ev;
}

THolder<TEvTxUserProxy::TEvProposeTransaction> TController::PrepareGlobalCommit(
        NIceDb::TNiceDb& db, const TReplication& replication, const TAssignedWriteTx& tx)
{
    CommittingTxId = tx.WriteTxId;
    auto proposal = MakeCommitProposal(tx.WriteTxId, GetCommitTablePaths(tx.Version));
    if (IsSchemaSync(replication.GetConfig()) || replication.HasExactSchemaVersions()) {
        // A CDC report can retire index targets while the proposal is outstanding.
        // Freeze the exact participants until the assignment itself is deleted.
        CatalogCommit.CopyFrom(proposal->Record.GetTransaction().GetCommitWrites());
        db.Table<Schema::TxIds>().Key(tx.Version.Step, tx.Version.TxId).Update(
            NIceDb::TUpdate<Schema::TxIds::CommitProposed>(true),
            NIceDb::TUpdate<Schema::TxIds::CommitProposal>(CatalogCommit.SerializeAsString()));
    }
    return proposal;
}

THolder<TEvTxUserProxy::TEvProposeTransaction> TController::RetryGlobalCommit(const TRowVersion& version) const {
    if (!CatalogCommit.HasWriteTxId()) {
        return MakeCommitProposal(CommittingTxId, GetCommitTablePaths(version));
    }
    Y_ABORT_UNLESS(CatalogCommit.GetWriteTxId() == CommittingTxId);
    auto proposal = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
    proposal->Record.MutableTransaction()->MutableCommitWrites()->CopyFrom(CatalogCommit);
    return proposal;
}

bool TController::IsHeartbeatParticipant(const TWorkerId& id) const {
    const auto* target = FindTarget(id);
    return target && target->GetDstState() != TReplication::EDstState::Removing && !target->IsIndexBuild()
        && target->GetKind() != TReplication::ETargetKind::SchemeObjectEvents;
}

size_t TController::CountHeartbeatParticipants() const {
    return CountIf(Workers, [this](const auto& item) {
        return IsHeartbeatParticipant(item.first);
    });
}

bool TController::HasPendingGlobalWrites(const TReplication& replication) const {
    if (CommittingTxId || !GlobalWriteTxs.GetAssignedTxIds().empty() || !PendingTxId.empty()) {
        return true;
    }
    const auto step = replication.GetDoneDrainStep();
    if (!step || !replication.HasTableTargets()) {
        return false;
    }
    return !AllTablesHaveCompleteWorkerSets(replication, CompleteWorkerSets)
        || WorkersByHeartbeat.empty() || CountHeartbeatParticipants() != WorkersWithHeartbeat.size()
        || WorkersByHeartbeat.begin()->first.Step < step || !CanCommitIndexBuilds(TRowVersion(step, 0));
}

bool TController::HasFreshHeartbeatQuorum(const TSchemaBarrier& barrier) const {
    if (!CountHeartbeatParticipants()) {
        return false;
    }

    if (const auto replication = GetSingle(); replication && replication->HasExactSchemaVersions()) {
        return HasExactQuorum(barrier.ExclusiveEnd());
    }
    const auto barrierVersion = TRowVersion::FromProto(barrier.Schema.GetVersion());
    return AllOf(Workers, [this, barrierVersion](const auto& item) {
        return !IsHeartbeatParticipant(item.first)
            || (item.second.HasHeartbeat() && item.second.GetHeartbeat() > barrierVersion);
    });
}

bool TController::HasUncommittedWriteTxBeforeSchemaChange(const TSchemaBarrier& barrier) const {
    return AnyOf(GlobalWriteTxs.GetAssignedTxIds(), [&barrier](const auto& assigned) {
        return ::Find(barrier.WriteTxIdsBeforeSchemaChange, assigned.second) != barrier.WriteTxIdsBeforeSchemaChange.end();
    });
}

bool TController::AllWritersAtChangefeedBarrier(const TSchemaBarrier& barrier) const {
    return barrier.Phase == ESchemaBarrierPhase::Altering && barrier.Schema.ChangefeedIdsSize()
        && barrier.ObjectEvent
        && !barrier.ExpectedWorkers.empty() && barrier.ReportedWorkers.size() == barrier.ExpectedWorkers.size()
        && IndexBuilds.empty() && CountHeartbeatParticipants() == barrier.ExpectedWorkers.size()
        && AllOf(Workers, [&](const auto& worker) {
            return !IsHeartbeatParticipant(worker.first) || barrier.ReportedWorkers.contains(worker.first);
        });
}

std::optional<TRowVersion> TController::ChangefeedCommitBoundary(ui64 writeTxId) const {
    for (const auto& [_, barrier] : SchemaBarriers) {
        if (IsIn(barrier.WriteTxIdsBeforeSchemaChange, writeTxId) && AllWritersAtChangefeedBarrier(barrier)) {
            return TRowVersion::FromProto(barrier.Schema.GetVersion());
        }
    }
    return std::nullopt;
}

std::optional<TRowVersion> TController::FirstSchemaCut() const {
    std::optional<TRowVersion> first;
    for (const auto& [_, barrier] : SchemaBarriers) {
        if (barrier.IsPendingTableDdl() && (!first || barrier.ExclusiveEnd() < *first)) {
            first = barrier.ExclusiveEnd();
        }
    }
    return first;
}

bool TController::HasExactQuorum(const TRowVersion& end) const {
    if (!CountHeartbeatParticipants() || (!PendingTxId.empty() && PendingTxId.begin()->first <= end)) {
        return false;
    }
    for (const auto& [id, worker] : Workers) {
        if (!IsHeartbeatParticipant(id) || (worker.HasHeartbeat() && worker.GetHeartbeat() >= end)) {
            continue;
        }
        // A resolved timestamp H covers only versions below H. A native
        // marker D, reported after durable CDC offset advancement, also
        // covers D itself, but only for the reporting partition.
        const auto* barrier = SchemaBarriers.FindPtr(std::make_pair(id.ReplicationId(), id.TargetId()));
        if (!barrier || !barrier->IsPendingTableDdl() || !barrier->ReportedWorkers.contains(id)
            || barrier->ExclusiveEnd() < end)
        {
            return false;
        }
    }
    return true;
}

bool TController::CanCloseSchemaCut(const TReplication& replication, const TRowVersion& end) const {
    const auto next = GlobalWriteTxs.GetWriteTxToCommit();
    return !CommittingTxId && !replication.WaitsForCatalogWalk()
        && !ReplicationsWithSourceOffsetMismatch.contains(replication.GetId())
        && (!next || next->Version > end) && FirstSchemaCut() == end
        && AllTablesHaveCompleteWorkerSets(replication, CompleteWorkerSets)
        && HasExactQuorum(end) && CanCommitIndexBuilds(end)
        && !AnyOf(SchemaBarriers, [this, end](const auto& item) {
            const auto& barrier = item.second;
            return BlocksGlobalCommit(barrier) || (barrier.IsPendingTableDdl() && barrier.ExclusiveEnd() == end
                && barrier.Phase == ESchemaBarrierPhase::Collecting);
        });
}

bool TController::CloseSchemaCut(NIceDb::TNiceDb& db, const TReplication& replication) {
    if (!replication.HasExactSchemaVersions()) {
        return false;
    }
    const auto cut = FirstSchemaCut();
    if (!cut || !CanCloseSchemaCut(replication, *cut)) {
        return false;
    }
    // There may be no writes at D. Persist the proven empty suffix without
    // advancing any worker's actual resolved timestamp.
    auto& frontier = CommittedVersions[replication.GetId()];
    if (frontier < *cut) {
        frontier = *cut;
        db.Table<Schema::Replications>().Key(replication.GetId()).Update(
            NIceDb::TUpdate<Schema::Replications::CommittedStep>(frontier.Step),
            NIceDb::TUpdate<Schema::Replications::CommittedTxId>(frontier.TxId));
    }
    return true;
}

bool TController::CanCommitWriteTx(const TAssignedWriteTx& tx) const {
    if (const auto replication = GetSingle(); replication && replication->HasExactSchemaVersions()) {
        const auto cut = FirstSchemaCut();
        return (!cut || tx.Version <= *cut) && HasExactQuorum(tx.Version);
    }
    return (!WorkersByHeartbeat.empty() && CountHeartbeatParticipants() == WorkersWithHeartbeat.size()
        && WorkersByHeartbeat.begin()->first >= tx.Version)
        || ChangefeedCommitBoundary(tx.WriteTxId).has_value();
}

bool TController::BlocksGlobalCommit(const TSchemaBarrier& barrier) const {
    switch (barrier.Phase) {
    case ESchemaBarrierPhase::Verifying:
        return !HasFreshHeartbeatQuorum(barrier);
    case ESchemaBarrierPhase::Collecting:
    case ESchemaBarrierPhase::Altering:
    case ESchemaBarrierPhase::Applied:
    case ESchemaBarrierPhase::Error:
        return false;
    }
    Y_ABORT("Unexpected schema barrier phase");
}

void TController::AdvanceVerifyingSchemaBarriers(NIceDb::TNiceDb& db) {
    for (auto& [key, barrier] : SchemaBarriers) {
        if (barrier.Phase != ESchemaBarrierPhase::Verifying
            || !HasFreshHeartbeatQuorum(barrier)
            || HasUncommittedWriteTxBeforeSchemaChange(barrier))
        {
            continue;
        }

        barrier.Phase = ESchemaBarrierPhase::Applied;
        db.Table<Schema::Targets>().Key(key.first, key.second).Update(
            NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(barrier.Phase)));
    }
}

class TController::TTxHeartbeat: public TTxBase {
    // TODO(ilnaz): configurable
    static constexpr ui32 MaxBatchSize = 1000;
    bool HadHeartbeats = false;
    bool ClosedSchemaCut = false;

    THolder<TEvTxUserProxy::TEvProposeTransaction> CommitProposal;

public:
    explicit TTxHeartbeat(TController* self)
        : TTxBase("TxHeartbeat", self)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_HEARTBEAT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"pending", Self->PendingHeartbeats.size()});

        Self->PendingRecheck = false;
        HadHeartbeats = !Self->PendingHeartbeats.empty();
        if (Self->Workers.empty()) {
            YDB_LOG_WARN_CTX(ctx, "There are no workers");
            Self->PendingHeartbeats.clear();
            return true;
        }

        auto replication = Self->GetSingle();
        if (!replication) {
            YDB_LOG_ERROR_CTX(ctx, "Ambiguous replication instance");
            Self->PendingHeartbeats.clear();
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        if (Self->ReplicationsWithSourceOffsetMismatch.contains(replication->GetId())) {
            Self->PendingHeartbeats.clear();
            return true;
        }

        ui32 i = 0;
        while (!Self->PendingHeartbeats.empty() && i++ < MaxBatchSize) {
            auto it = Self->PendingHeartbeats.begin();
            const auto& id = it->first;
            const auto& version = it->second;

            if (!Self->Workers.contains(id) || Self->RemoveQueue.contains(id) || !Self->IsHeartbeatParticipant(id)) {
                Self->PendingHeartbeats.erase(it);
                continue;
            }

            auto& worker = Self->Workers[id];
            if (worker.HasHeartbeat()) {
                const auto& prevVersion = worker.GetHeartbeat();
                if (version < prevVersion) {
                    Self->PendingHeartbeats.erase(it);
                    continue;
                }

                auto jt = Self->WorkersByHeartbeat.find(prevVersion);
                if (jt != Self->WorkersByHeartbeat.end()) {
                    jt->second.erase(id);
                    if (jt->second.empty()) {
                        Self->WorkersByHeartbeat.erase(jt);
                    }
                }
            }

            worker.SetHeartbeat(version);
            Self->WorkersWithHeartbeat.insert(id);
            Self->WorkersByHeartbeat[version].insert(id);

            db.Table<Schema::Workers>().Key(id.ReplicationId(), id.TargetId(), id.WorkerId()).Update(
                NIceDb::TUpdate<Schema::Workers::HeartbeatVersionStep>(version.Step),
                NIceDb::TUpdate<Schema::Workers::HeartbeatVersionTxId>(version.TxId)
            );

            Self->PendingHeartbeats.erase(it);
        }

        if (Self->CommittingTxId || replication->WaitsForCatalogWalk()) {
            return true; // finish the current commit and apply the pending catalog walk first
        }

        Self->AdvanceVerifyingSchemaBarriers(db);

        if (AnyOf(Self->SchemaBarriers, [this](const auto& item) {
            return Self->BlocksGlobalCommit(item.second);
        })) {
            return true; // global consistency is temporarily degraded
        }

        ClosedSchemaCut = Self->CloseSchemaCut(db, *replication);
        const auto nextWriteTx = Self->GlobalWriteTxs.GetWriteTxToCommit();
        if (!nextWriteTx) {
            return true; // nothing to commit
        }

        if (!Self->CanCommitWriteTx(*nextWriteTx)) {
            return true;
        }

        if (!Self->CanCommitIndexBuilds(nextWriteTx->Version)) {
            return true;
        }

        if (!AllTablesHaveCompleteWorkerSets(*replication, Self->CompleteWorkerSets)) {
            return true;
        }

        CommitProposal = Self->PrepareGlobalCommit(db, *replication, *nextWriteTx);

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete",
            {"pending", Self->PendingHeartbeats.size()});

        Self->TabletCounters->Simple()[COUNTER_WORKERS_WITH_HEARTBEAT] = Self->WorkersWithHeartbeat.size();
        Self->TabletCounters->Simple()[COUNTER_WORKERS_PENDING_HEARTBEAT] = Self->PendingHeartbeats.size();

        if (CommitProposal && !Self->ReplicationsWithSourceOffsetMismatch.empty()) {
            Self->CommittingTxId = 0;
            CommitProposal.Reset();
        }
        if (auto& ev = CommitProposal) {
            YDB_LOG_NOTICE_CTX(ctx, "Propose commit",
                {"writeTxId", Self->CommittingTxId});
            ctx.Send(MakeTxProxyID(), std::move(ev), 0, Self->CommittingTxId);
        }

        if (ClosedSchemaCut) {
            Self->ProgressChecksumsAndAlters(ctx);
        }
        if (HadHeartbeats && Self->ReplicationsWithSourceOffsetMismatch.empty()) {
            Self->RunTxIndexBuild(ctx);
        }

        for (const auto replicationId : Self->DeferredAlters) {
            if (!Self->HasPendingAlter(replicationId)) {
                ctx.Send(ctx.SelfID, new TEvPrivate::TEvResumeDeferredAlter(replicationId));
            }
        }

        if (HadHeartbeats) {
            Self->RemoveParentsWithReadyChildren(ctx);
        }

        if (Self->PendingHeartbeats || Self->PendingRecheck) {
            Self->Execute(new TTxHeartbeat(Self), ctx);
        } else {
            Self->ProcessHeartbeatsInFlight = false;
        }
    }

}; // TTxHeartbeat

void TController::RunTxHeartbeat(const TActorContext& ctx) {
    PendingRecheck = true;
    if (!ProcessHeartbeatsInFlight) {
        ProcessHeartbeatsInFlight = true;
        Execute(new TTxHeartbeat(this), ctx);
    }
}

class TController::TTxCommitChanges: public TTxBase {
    TEvTxUserProxy::TEvProposeTransactionStatus::TPtr Status;
    THolder<TEvTxUserProxy::TEvProposeTransaction> CommitProposal;

public:
    explicit TTxCommitChanges(TController* self, TEvTxUserProxy::TEvProposeTransactionStatus::TPtr& ev)
        : TTxBase("TxCommitChanges", self)
        , Status(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_COMMIT_CHANGES;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"writeTxId", Self->CommittingTxId});

        auto replication = Self->GetSingle();
        if (!replication) {
            YDB_LOG_ERROR_CTX(ctx, "Ambiguous replication instance");
            return true;
        }

        const auto committingWriteTx = Self->GlobalWriteTxs.FindWriteTx(Self->CommittingTxId);
        Y_ABORT_UNLESS(committingWriteTx);
        const auto writeTxEnd = committingWriteTx->Version;

        const auto& record = Status->Get()->Record;
        const auto status = static_cast<TEvTxUserProxy::TEvProposeTransactionStatus::EStatus>(record.GetStatus());
        if (status != TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete) {
            YDB_LOG_WARN_CTX(ctx, "Error committing changes",
                {"writeTxId", Self->CommittingTxId},
                {"issues", NYql::IssuesFromMessageAsString(record.GetIssues())});
            Self->TabletCounters->Cumulative()[COUNTER_ERROR_COMMITTING_CHANGES] += 1;

            if (!Self->ReplicationsWithSourceOffsetMismatch.contains(replication->GetId())) {
                CommitProposal = Self->RetryGlobalCommit(writeTxEnd);
            } else {
                Self->WriteTxIdToCommitBackoff.erase(Self->CommittingTxId);
                Self->CommittingTxId = 0;
            }
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);

        for (auto& [key, build] : Self->IndexBuilds) {
            const bool joining = build.GetPhase() == NKikimrReplication::TIndexBuildState::JOINING;
            if (joining && writeTxEnd >= TRowVersion::FromProto(build.GetJoinVersion())) {
                build.SetPhase(NKikimrReplication::TIndexBuildState::MAKING_READY);
                Self->SaveIndexBuild(db, key, build);
            }
        }
        auto& frontier = Self->CommittedVersions[replication->GetId()];
        const auto boundary = replication->HasExactSchemaVersions() ? std::nullopt
            : Self->ChangefeedCommitBoundary(Self->CommittingTxId);
        frontier = Max(frontier, boundary ? Min(writeTxEnd, *boundary) : writeTxEnd);
        db.Table<Schema::Replications>().Key(replication->GetId()).Update(
            NIceDb::TUpdate<Schema::Replications::CommittedStep>(frontier.Step),
            NIceDb::TUpdate<Schema::Replications::CommittedTxId>(frontier.TxId)
        );
        Self->GlobalWriteTxs.ConfirmWriteTxCommit(Self->CommittingTxId);
        Self->CatalogCommit.Clear();
        Self->SaveGlobalWriteTxs(db);
        const auto nextWriteTx = Self->GlobalWriteTxs.GetWriteTxToCommit();
        Self->CommittingTxId = 0;
        if (Self->ReplicationsWithSourceOffsetMismatch.contains(replication->GetId())) {
            return true;
        }

        Self->AdvanceVerifyingSchemaBarriers(db);
        Self->CloseSchemaCut(db, *replication);

        if (replication->WaitsForCatalogWalk() || !nextWriteTx || !Self->CanCommitWriteTx(*nextWriteTx)) {
            return true;
        }

        if (AnyOf(Self->SchemaBarriers, [this](const auto& item) {
            return Self->BlocksGlobalCommit(item.second);
        })) {
            return true;
        }

        if (!Self->CanCommitIndexBuilds(nextWriteTx->Version)) {
            return true;
        }

        if (!AllTablesHaveCompleteWorkerSets(*replication, Self->CompleteWorkerSets)) {
            return true;
        }

        CommitProposal = Self->PrepareGlobalCommit(db, *replication, *nextWriteTx);

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        Self->TabletCounters->Simple()[COUNTER_ASSIGNED_TX_IDS] = Self->GlobalWriteTxs.GetAssignedTxIds().size();

        if (CommitProposal && !Self->ReplicationsWithSourceOffsetMismatch.empty()) {
            Self->WriteTxIdToCommitBackoff.erase(Self->CommittingTxId);
            Self->CommittingTxId = 0;
            CommitProposal.Reset();
        }
        if (auto& ev = CommitProposal) {
            YDB_LOG_NOTICE_CTX(ctx, "Propose commit",
                {"writeTxId", Self->CommittingTxId});
            ctx.Send(MakeTxProxyID(), std::move(ev), 0, Self->CommittingTxId);
        }

        if (!Self->CommittingTxId && Self->DeferredSchemaRound) {
            auto round = std::move(Self->DeferredSchemaRound);
            Self->RunTxSchemaSyncRoundResult(round, ctx);
        }

        Self->ProgressChecksumsAndAlters(ctx);
        Self->RunTxIndexBuild(ctx);
        if (!Self->PendingTxId.empty()) {
            Self->RunTxAssignTxId(ctx);
        }

        for (const auto replicationId : Self->DeferredAlters) {
            if (!Self->HasPendingAlter(replicationId)) {
                ctx.Send(ctx.SelfID, new TEvPrivate::TEvResumeDeferredAlter(replicationId));
            }
        }
    }

}; // TTxCommitChanges

void TController::Handle(TEvTxUserProxy::TEvProposeTransactionStatus::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    const auto status = static_cast<TEvTxUserProxy::TEvProposeTransactionStatus::EStatus>(ev->Get()->Record.GetStatus());
    if (status == TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete) {
        WriteTxIdToCommitBackoff.erase(ev->Cookie);
        ProcessCommitStatus(ev, ctx);
        return;
    }

    const auto kind = FindCommitKind(ev->Cookie);
    if (!kind) {
        WriteTxIdToCommitBackoff.erase(ev->Cookie);
        ProcessCommitStatus(ev, ctx);
        return;
    }

    auto& backoff = WriteTxIdToCommitBackoff.try_emplace(ev->Cookie, CommitRetryInitialDelay, CommitRetryMaxDelay)
        .first->second;
    const auto delay = Min(backoff.Next(), CommitRetryMaxDelay);
    YDB_LOG_WARN_CTX(ctx, "Delay commit retry",
        {"writeTxId", ev->Cookie},
        {"status", static_cast<ui32>(status)},
        {"iteration", backoff.GetIteration()},
        {"delayMs", delay.MilliSeconds()});
    ctx.Schedule(delay, new TEvPrivate::TEvRetryCommit(*kind, std::move(ev)));
}

void TController::Handle(TEvPrivate::TEvRetryCommit::TPtr& ev, const TActorContext& ctx) {
    auto& status = ev->Get()->Status;
    if (FindCommitKind(status->Cookie) != ev->Get()->Kind) {
        WriteTxIdToCommitBackoff.erase(status->Cookie);
        return;
    }

    ProcessCommitStatus(status, ctx);
}

std::optional<TEvPrivate::TEvRetryCommit::EKind> TController::FindCommitKind(ui64 writeTxId) const {
    if (IndexCommits.contains(writeTxId)) {
        return TEvPrivate::TEvRetryCommit::EKind::Index;
    }
    if (writeTxId == CommittingTxId) {
        return TEvPrivate::TEvRetryCommit::EKind::Global;
    }
    return std::nullopt;
}

void TController::ProcessCommitStatus(TEvTxUserProxy::TEvProposeTransactionStatus::TPtr& ev, const TActorContext& ctx) {
    if (auto commit = IndexCommits.find(ev->Cookie); commit != IndexCommits.end()) {
        const auto status = static_cast<TEvTxUserProxy::TEvProposeTransactionStatus::EStatus>(ev->Get()->Record.GetStatus());
        const auto build = IndexBuilds.find(commit->second);
        if (build == IndexBuilds.end() || IsCancelledIndexBuild(build->second)) {
            WriteTxIdToCommitBackoff.erase(ev->Cookie);
        }
        IndexCommits.erase(commit);
        if (status == TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete) {
            // Completion is persisted by the next index-build transaction.
            CompletedIndexCommits.insert(ev->Cookie);
        }

        RunTxIndexBuild(ctx);
        return;
    }

    if (ev->Cookie != CommittingTxId) {
        YDB_LOG_ERROR_CTX(ctx, "Cookie mismatch",
            {"expected", CommittingTxId},
            {"got", ev->Cookie});
        return;
    }

    Execute(new TTxCommitChanges(this, ev), ctx);
}

}
