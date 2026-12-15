#include "controller_impl.h"
#include "dst_schema_changer.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>

#include <algorithm>
#include <tuple>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

using TBuild = NKikimrReplication::TIndexBuildState;
using TBuildTargetKey = TIndexBuilds::key_type;
using TBuildGroupKey = std::tuple<ui64, ui64, TString>;

TBuildGroupKey MakeBuildGroupKey(ui64 replicationId, const TBuild& build, const TReplication::ITarget& target) {
    return {replicationId, build.GetSnapshotTxId(), target.GetSrcIndexPath()};
}

TVector<TBuildTargetKey> FindBuildTargets(const TIndexBuilds& builds, const TReplication& replication,
        const TBuild& build, const TReplication::ITarget& target)
{
    const auto group = MakeBuildGroupKey(replication.GetId(), build, target);
    TVector<TBuildTargetKey> targets;
    for (const auto& [key, candidate] : builds) {
        if (key.first != replication.GetId() || candidate.GetSnapshotTxId() != build.GetSnapshotTxId()) {
            continue;
        }
        const auto* member = replication.FindTarget(key.second);
        if (member && MakeBuildGroupKey(key.first, candidate, *member) == group) {
            targets.push_back(key);
        }
    }
    return targets;
}

struct TIndexJoin {
    TVector<TBuildTargetKey> Targets;
    TRowVersion Boundary = TRowVersion::Min();
    bool Ready = true;
};

ui64 GetCommitInterval(const TReplication& replication) {
    return replication.GetConfig().GetConsistencySettings().GetGlobal().GetCommitIntervalMilliSeconds();
}

TRowVersion IntervalEnd(const TRowVersion& version, ui64 interval) {
    return TRowVersion((version.Step / interval + 1) * interval, 0);
}

TRowVersion IntervalBegin(const TRowVersion& version, ui64 interval) {
    return TRowVersion(version.Step / interval * interval, 0);
}

bool IsValidCheckpoint(const NKikimrReplication::TIndexBuildProgress& progress,
        const NKikimrReplication::TIndexBuildProgress& previous)
{
    if (progress.GetOffset() < previous.GetOffset()) {
        return false;
    }

    const auto maxVersion = TRowVersion::FromProto(progress.GetMaxVersion());
    const auto previousMaxVersion = TRowVersion::FromProto(previous.GetMaxVersion());
    if (previous.HasSwitchOffset()) {
        if (!progress.HasSwitchOffset() || progress.GetSwitchOffset() != previous.GetSwitchOffset()) {
            return false;
        }

        if (maxVersion != previousMaxVersion) {
            return false;
        }
    }

    const auto heartbeat = TRowVersion::FromProto(progress.GetHeartbeat());
    const auto previousHeartbeat = TRowVersion::FromProto(previous.GetHeartbeat());
    if (previous.HasHeartbeat() && heartbeat < previousHeartbeat) {
        return false;
    }

    return maxVersion >= previousMaxVersion
        && (!progress.HasSwitchOffset() || progress.GetSwitchOffset() <= progress.GetOffset());
}

} // namespace

bool TController::IsCancelledIndexBuild(const TBuild& build) {
    return build.GetPhase() == TBuild::CANCELLING || build.GetPhase() == TBuild::CANCELLED;
}

bool TController::IsJoinedIndexBuild(const TBuild& build, const TRowVersion& version) {
    return !IsCancelledIndexBuild(build)
        && build.GetPhase() != TBuild::FILLING
        && version >= TRowVersion::FromProto(build.GetJoinVersion());
}

void TController::SaveIndexBuild(NIceDb::TNiceDb& db, const std::pair<ui64, ui64>& key, const TBuild& build) {
    db.Table<Schema::Targets>().Key(key.first, key.second).Update(
        NIceDb::TUpdate<Schema::Targets::IndexBuild>(build.SerializeAsString())
    );
}

TVector<TString> TController::GetCommitTablePaths(const TRowVersion& version) const {
    TVector<TString> paths;
    const auto replication = GetSingle();
    if (!replication) {
        return paths;
    }

    for (const auto* target : replication->GetTargets()) {
        if (target->GetDstState() == TReplication::EDstState::Removing) {
            continue;
        }
        if (target->GetKind() == TReplication::ETargetKind::SchemeObjectEvents) {
            continue;
        }

        const auto it = IndexBuilds.find({replication->GetId(), target->GetId()});
        if (it != IndexBuilds.end() && !IsJoinedIndexBuild(it->second, version)) {
            continue;
        }

        paths.push_back(target->GetDstPath());
    }

    return paths;
}

bool TController::CanCommitIndexBuilds(const TRowVersion& version) const {
    for (const auto& [key, build] : IndexBuilds) {
        const auto replication = Find(key.first);
        const auto* target = replication ? replication->FindTarget(key.second) : nullptr;
        if (!target || target->GetDstState() == TReplication::EDstState::Removing || !IsJoinedIndexBuild(build, version)) {
            continue;
        }

        if (build.AssignmentsSize() || !CompleteWorkerSets.contains(key)) {
            return false;
        }

        const auto workers = target->GetWorkers();
        if (workers.empty()) {
            return false;
        }

        for (const auto wid : workers) {
            const auto it = IndexBuildProgress.find(TWorkerId(key.first, key.second, wid));
            if (it == IndexBuildProgress.end() || !it->second.HasHeartbeat()) {
                return false;
            }

            if (TRowVersion::FromProto(it->second.GetHeartbeat()) < version) {
                return false;
            }
        }
    }

    return true;
}

class TController::TTxIndexBuild: public TTxBase {
    TVector<std::pair<ui64, THolder<TEvService::TEvIndexBuildProgressResult>>> Checkpoints;
    TVector<std::tuple<ui64, ui64, THolder<TEvService::TEvTxIdResult>>> Assignments;
    TVector<std::pair<ui64, TVector<TString>>> Commits;
    bool QueuedExactVersions = false;

    void Checkpoint(NIceDb::TNiceDb& db) {
        while (!Self->PendingIndexBuildProgress.empty()) {
            auto ev = std::move(Self->PendingIndexBuildProgress.front());
            Self->PendingIndexBuildProgress.pop_front();
            const auto& record = ev->Get()->Record;
            const auto id = TWorkerId::Parse(record.GetWorker());
            const auto* target = Self->FindTarget(id);
            if (!target || !target->IsIndexBuild() || !Self->IsValidWorker(id) || !record.HasProgress()) {
                continue;
            }

            if (!Self->HasWorkerSession(id, ev->Sender.NodeId())) {
                continue;
            }

            const auto& progress = record.GetProgress();
            auto& previous = Self->IndexBuildProgress[id];
            if (!IsValidCheckpoint(progress, previous)) {
                continue;
            }

            previous.CopyFrom(progress);
            db.Table<Schema::IndexBuildWorkers>().Key(id.ReplicationId(), id.TargetId(), id.WorkerId()).Update(
                NIceDb::TUpdate<Schema::IndexBuildWorkers::Progress>(progress.SerializeAsString())
            );
            auto reply = MakeHolder<TEvService::TEvIndexBuildProgressResult>();
            reply->Record.CopyFrom(record);
            reply->Record.MutableController()->SetTabletId(Self->TabletID());
            reply->Record.MutableController()->SetGeneration(Self->Executor()->Generation());
            Checkpoints.emplace_back(ev->Sender.NodeId(), std::move(reply));
        }
    }

    void Assign(NIceDb::TNiceDb& db) {
        for (auto it = Self->PendingIndexTxIds.begin(); it != Self->PendingIndexTxIds.end();) {
            const auto id = TWorkerId::Parse((*it)->Get()->Record.GetWorker());
            const auto key = std::make_pair(id.ReplicationId(), id.TargetId());
            auto buildIt = Self->IndexBuilds.find(key);
            auto* target = Self->FindTarget(id);
            const bool activeBuild = buildIt != Self->IndexBuilds.end() && !IsCancelledIndexBuild(buildIt->second);
            const bool activeTarget = target && target->GetDstState() != TReplication::EDstState::Removing;
            if (!activeBuild || !activeTarget || !Self->HasWorkerSession(id, (*it)->Sender.NodeId())
                || Self->ReplicationsWithSourceOffsetMismatch.contains(id.ReplicationId()))
            {
                it = Self->PendingIndexTxIds.erase(it);
                continue;
            }

            auto& build = buildIt->second;
            const auto replication = Self->Find(key.first);
            const auto interval = GetCommitInterval(*replication);
            auto reply = MakeHolder<TEvService::TEvTxIdResult>(Self->TabletID(), Self->Executor()->Generation());
            id.Serialize(*reply->Record.MutableWorker());
            const auto join = TRowVersion::FromProto(build.GetJoinVersion());
            const bool exact = replication->HasExactSchemaVersions();
            if (exact && build.GetPhase() != TBuild::FILLING) {
                if (const auto error = Self->QueueExactWriteTxIds(*it, id, join)) {
                    reply->Record.SetError(error);
                    Assignments.emplace_back((*it)->Sender.NodeId(), (*it)->Cookie, std::move(reply));
                    it = Self->PendingIndexTxIds.erase(it);
                    continue;
                }
                QueuedExactVersions |= !Self->PendingTxId.empty();
            }

            auto& versions = *(*it)->Get()->Record.MutableVersions();
            int waiting = 0;
            for (int i = 0; i < versions.size(); ++i) {
                const auto version = TRowVersion::FromProto(versions.Get(i));
                const bool global = build.GetPhase() != TBuild::FILLING && version >= join;
                if (global && replication->DrainsGlobalWrites() && version.Step >= replication->GetDoneDrainStep()) {
                    reply->Record.SetDrainAtStep(Max(join.Step, replication->GetDoneDrainStep()));
                    continue;
                }
                if (global && exact) {
                    continue; // Assigned by TTxAssignTxId together with ordinary table writes.
                }
                auto end = IntervalEnd(version, interval);
                ui64 txId = 0;
                if (global) {
                    const auto writeTx = Self->GlobalWriteTxs.AssignIndexWriteTx(end, join, Self->CommittingTxId);
                    Self->SaveGlobalWriteTxs(db);
                    if (writeTx) {
                        txId = writeTx->WriteTxId;
                    }
                } else {
                    if (build.GetPhase() != TBuild::FILLING) {
                        end = Min(end, join);
                    }

                    for (const auto& assigned : build.GetAssignments()) {
                        if (TRowVersion::FromProto(assigned.GetVersion()) >= end) {
                            txId = assigned.GetWriteTxId();
                            break;
                        }
                    }

                    if (!txId && build.AssignmentsSize() >= MaxOpenTxIds) {
                        auto& last = *build.MutableAssignments(build.AssignmentsSize() - 1);
                        txId = last.GetWriteTxId();
                        // An in-flight commit cannot be expanded; wait for it
                        // and allocate its successor from the same scope.
                        if (Self->IndexCommits.contains(txId)) {
                            txId = 0;
                        } else {
                            end.ToProto(last.MutableVersion());
                            Self->SaveIndexBuild(db, key, build);
                        }
                    }

                    if (!txId && Self->AllocatedTxIds->Count() > 0 && build.AssignmentsSize() < MaxOpenTxIds) {
                        txId = *Self->AllocatedTxIds->Extract();
                        auto& assigned = *build.AddAssignments();
                        end.ToProto(assigned.MutableVersion());
                        assigned.SetWriteTxId(txId);
                        std::sort(build.MutableAssignments()->begin(), build.MutableAssignments()->end(),
                            [](const auto& lhs, const auto& rhs) {
                                return TRowVersion::FromProto(lhs.GetVersion()) < TRowVersion::FromProto(rhs.GetVersion());
                            });
                        Self->SaveIndexBuild(db, key, build);
                    }
                }

                if (!txId) {
                    // Retain only unassigned versions for the next allocator refill.
                    versions.SwapElements(waiting++, i);
                    continue;
                }

                auto& assigned = *reply->Record.AddVersionTxIds();
                end.ToProto(assigned.MutableVersion());
                assigned.SetTxId(txId);
                const auto begin = IntervalBegin(version, interval);
                (global ? Max(begin, join) : begin).ToProto(assigned.MutableBegin());
            }

            if (reply->Record.VersionTxIdsSize() || reply->Record.HasDrainAtStep()) {
                Assignments.emplace_back((*it)->Sender.NodeId(), (*it)->Cookie, std::move(reply));
            }

            if (waiting) {
                versions.DeleteSubrange(waiting, versions.size() - waiting);
                ++it;
            } else {
                it = Self->PendingIndexTxIds.erase(it);
            }
        }
    }

    std::optional<TRowVersion> FindScanHeartbeat(const TBuildTargetKey& key, const TReplication::ITarget& target) const {
        if (!Self->CompleteWorkerSets.contains(key)) {
            return std::nullopt;
        }
        const auto workers = target.GetWorkers();
        if (workers.empty()) {
            return std::nullopt;
        }

        auto heartbeat = TRowVersion::Max();
        for (const auto workerId : workers) {
            const auto it = Self->IndexBuildProgress.find(TWorkerId(key.first, key.second, workerId));
            if (it == Self->IndexBuildProgress.end() || !it->second.HasSwitchOffset() || !it->second.HasHeartbeat()) {
                return std::nullopt;
            }
            heartbeat = Min(heartbeat, TRowVersion::FromProto(it->second.GetHeartbeat()));
        }
        return heartbeat;
    }

    void StartIndexJoins(NIceDb::TNiceDb& db, const TMap<TBuildGroupKey, TIndexJoin>& joins) {
        for (const auto& [group, pending] : joins) {
            if (!pending.Ready) {
                continue;
            }

            const auto replicationId = std::get<0>(group);
            const auto replication = Self->Find(replicationId);
            const auto interval = GetCommitInterval(*replication);
            // Every already issued interval ends before or at C. Taking
            // the next boundary after the last global interval also
            // excludes an already proposed commit, including after reboot.
            auto join = Max(pending.Boundary, IntervalEnd(Self->CommittedVersions[replicationId], interval));
            if (const auto& assignedTxIds = Self->GlobalWriteTxs.GetAssignedTxIds(); !assignedTxIds.empty()) {
                join = Max(join, IntervalEnd(assignedTxIds.rbegin()->first.To, interval));
            }

            // The first joint commit consumes a version even with no data.
            // If all slots are in use, commit completion retries the join.
            const bool started = replication->HasExactSchemaVersions()
                ? Self->GlobalWriteTxs.StartExactIndexJoin(join,
                    AppData()->ReplicationConfig.GetMaxExactGlobalWriteVersions(), Self->PendingTxId)
                : Self->GlobalWriteTxs.StartIndexJoin(join);
            if (started) {
                for (const auto& key : pending.Targets) {
                    auto& build = Self->IndexBuilds.at(key);
                    join.ToProto(build.MutableJoinVersion());
                    build.SetPhase(TBuild::JOINING);
                    Self->SaveIndexBuild(db, key, build);
                }
                Self->SaveGlobalWriteTxs(db);
            }
        }
    }

    void Progress(NIceDb::TNiceDb& db) {
        TMap<TBuildGroupKey, TIndexJoin> joins;
        for (auto& [key, build] : Self->IndexBuilds) {
            auto replication = Self->Find(key.first);
            auto* target = replication ? replication->FindTarget(key.second) : nullptr;
            if (!target || Self->ReplicationsWithSourceOffsetMismatch.contains(key.first)
                || target->GetDstState() == TReplication::EDstState::Removing)
            {
                continue;
            }

            const bool unfinished = build.GetPhase() == TBuild::FILLING || build.GetPhase() == TBuild::JOINING;
            const bool finishing = replication->GetDesiredState() == TReplication::EState::Done;
            if (unfinished && finishing && !Self->HasActiveSchemaBarrier(key.first)) {
                // Stop every writer before dropping its table. Persist this
                // phase and its paused destination before starting cancellation.
                build.SetPhase(TBuild::CANCELLING);
                target->SetDstState(TReplication::EDstState::Paused);
                db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                    NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState())
                );
                Self->SaveIndexBuild(db, key, build);
            }

            if (IsCancelledIndexBuild(build)) {
                continue;
            }

            auto& assignments = *build.MutableAssignments();
            for (auto it = assignments.begin(); it != assignments.end();) {
                if (Self->CompletedIndexCommits.erase(it->GetWriteTxId())) {
                    it = assignments.erase(it);
                    Self->SaveIndexBuild(db, key, build);
                } else {
                    ++it;
                }
            }
            if (build.GetPhase() != TBuild::FILLING && assignments.empty()) {
                continue;
            }
            const auto heartbeat = FindScanHeartbeat(key, *target);
            if (build.GetPhase() == TBuild::FILLING && !replication->DrainsGlobalWrites()) {
                auto& join = joins[MakeBuildGroupKey(key.first, build, *target)];
                join.Targets.push_back(key);
                auto maxVersion = TRowVersion::Min();
                // Retired partitions may have applied scan rows newer than the
                // current heartbeat. Their persisted maximum still bounds C.
                for (const auto& [id, progress] : Self->IndexBuildProgress) {
                    if (id.ReplicationId() == key.first && id.TargetId() == key.second) {
                        maxVersion = Max(maxVersion, TRowVersion::FromProto(progress.GetMaxVersion()));
                    }
                }
                if (!heartbeat || *heartbeat <= maxVersion) {
                    join.Ready = false;
                } else {
                    join.Boundary = Max(join.Boundary, IntervalEnd(*heartbeat, GetCommitInterval(*replication)));
                    for (const auto& assigned : build.GetAssignments()) {
                        join.Boundary = Max(join.Boundary, TRowVersion::FromProto(assigned.GetVersion()));
                    }
                }
            }

            if (heartbeat && build.AssignmentsSize()) {
                const auto& assigned = build.GetAssignments(0);
                const auto version = TRowVersion::FromProto(assigned.GetVersion());
                if (*heartbeat >= version && !Self->IndexCommits.contains(assigned.GetWriteTxId())) {
                    Self->IndexCommits.emplace(assigned.GetWriteTxId(), key);
                    Commits.emplace_back(assigned.GetWriteTxId(), TVector<TString>{target->GetDstPath()});
                }
            }
        }
        StartIndexJoins(db, joins);
    }

public:
    explicit TTxIndexBuild(TController* self)
        : TTxBase("TxIndexBuild", self)
    {}

    TTxType GetTxType() const override {
        return TXTYPE_INDEX_BUILD;
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        Checkpoint(db);
        Progress(db);
        Assign(db);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Self->IndexBuildTxInFlight = false;
        if (!Self->ReplicationsWithSourceOffsetMismatch.empty()) {
            for (const auto& [txId, _] : Commits) {
                Self->IndexCommits.erase(txId);
            }
            return;
        }
        for (auto& [node, ev] : Checkpoints) {
            ctx.Send(MakeReplicationServiceId(node), std::move(ev));
        }
        for (auto& [node, cookie, ev] : Assignments) {
            ctx.Send(MakeReplicationServiceId(node), std::move(ev), 0, cookie);
        }
        for (auto& [txId, paths] : Commits) {
            ctx.Send(MakeTxProxyID(), MakeCommitProposal(txId, paths).Release(), 0, txId);
        }
        for (const auto& [key, build] : Self->IndexBuilds) {
            if (build.GetPhase() == TBuild::CANCELLING) {
                auto replication = Self->Find(key.first);
                auto* target = replication ? replication->FindTarget(key.second) : nullptr;
                // DROP now owns target shutdown and source cleanup. Retiring its
                // remover here can strand a queued operation after recovery.
                if (target && replication->GetState() != TReplication::EState::Removing) {
                    target->Shutdown(ctx);
                    const auto workers = target->GetWorkers();
                    for (const auto wid : workers) {
                        const TWorkerId id(key.first, key.second, wid);
                        if (!Self->RemoveQueue.contains(id)) {
                            ctx.Send(ctx.SelfID, new TEvPrivate::TEvRemoveWorker(key.first, key.second, wid));
                        }
                    }
                    if (workers.empty()) {
                        Self->StartIndexReady(key, ctx);
                    }
                }
            } else if (build.GetPhase() == TBuild::MAKING_READY) {
                Self->StartIndexReady(key, ctx);
            }
        }
        if (QueuedExactVersions) {
            Self->RunTxAssignTxId(ctx);
        }
        if (!Self->IndexBuilds.empty() || !Self->PendingIndexTxIds.empty()) {
            Self->AllocateTxIds(ctx);
        }

        Self->RunTxHeartbeat(ctx);
    }
};

void TController::RunTxIndexBuild(const TActorContext& ctx) {
    if (!IndexBuildTxInFlight && !IndexBuilds.empty()) {
        IndexBuildTxInFlight = true;
        Execute(new TTxIndexBuild(this), ctx);
    }
}

void TController::Handle(TEvService::TEvIndexBuildProgress::TPtr& ev, const TActorContext& ctx) {
    PendingIndexBuildProgress.push_back(std::move(ev));
    RunTxIndexBuild(ctx);
}

void TController::StartIndexReady(const std::pair<ui64, ui64>& key, const TActorContext& ctx) {
    if (IndexReadyActors.contains(key)) {
        return;
    }

    auto replication = Find(key.first);
    auto* target = replication ? replication->FindTarget(key.second) : nullptr;
    const auto* base = target ? replication->FindBaseTableTarget(*target) : nullptr;
    if (!base) {
        return;
    }

    const auto& build = IndexBuilds.at(key);
    const bool cancelling = build.GetPhase() == TBuild::CANCELLING;
    const bool finishing = replication->GetDesiredState() == TReplication::EState::Done;
    const auto state = replication->GetState();
    if (state != TReplication::EState::Ready && !(finishing && state == TReplication::EState::Paused)) {
        return;
    }

    const auto members = FindBuildTargets(IndexBuilds, *replication, build, *target);
    if (members.empty() || members.front() != key) {
        return;
    }

    for (const auto& memberKey : members) {
        if (IndexBuilds.at(memberKey).GetPhase() != build.GetPhase()) {
            return;
        }
        const auto* member = replication->FindTarget(memberKey.second);
        const bool paused = member->GetDstState() == TReplication::EDstState::Paused;
        if (cancelling) {
            if (!paused || !member->GetWorkers().empty()) {
                return;
            }
        } else if (member->GetDstState() != TReplication::EDstState::Ready && !(finishing && paused)) {
            return;
        }
    }

    const TSchemaChangeDstAlterSettings settings{
        .TxId = build.GetReadyTxId(),
        .GlobalConsistency = true,
        .IndexName = SplitPath(target->GetSrcIndexPath()).back(),
        .SnapshotTxId = build.GetSnapshotTxId(),
        .CancelIndex = cancelling,
        .IndexPathId = build.GetDstIndexPathId(),
        .ReplicationPathId = replication->GetPathId(),
    };
    IndexReadyActors[key] = ctx.Register(CreateSchemaChangeDstAlterer(ctx.SelfID,
        replication->GetSchemeShardId(), key.first, key.second, TReplication::ETargetKind::Table,
        base->GetDstPathId(), {}, settings));
}

class TController::TTxIndexReady: public TTxBase {
    TEvPrivate::TEvSchemaChangeDstAlterTxId::TPtr TxIdEvent;
    TEvPrivate::TEvSchemaChangeDstAlterResult::TPtr ResultEvent;
    ui64 SavedTxId = 0;
    bool Finished = false;
    TReplication::TPtr Replication;

    void CancelIndexTarget(NIceDb::TNiceDb& db, const TBuildTargetKey& key, TBuild& build) {
        build.SetPhase(TBuild::CANCELLED);
        build.ClearAssignments();
        // The implementation table was removed by CancelIndexBuild.
        // The deferred DONE alter must not try to detach it.
        Replication->FindTarget(key.second)->SetDstPathId({});
        db.Table<Schema::Targets>().Key(key.first, key.second).Update(
            NIceDb::TUpdate<Schema::Targets::DstPathOwnerId>(InvalidOwnerId),
            NIceDb::TUpdate<Schema::Targets::DstPathLocalId>(InvalidLocalPathId)
        );
        for (auto progress = Self->IndexBuildProgress.begin(); progress != Self->IndexBuildProgress.end();) {
            const auto& id = progress->first;
            if (id.ReplicationId() == key.first && id.TargetId() == key.second) {
                db.Table<Schema::IndexBuildWorkers>().Key(key.first, key.second, id.WorkerId()).Delete();
                Self->IndexBuildProgress.erase(progress++);
            } else {
                ++progress;
            }
        }
    }

public:
    TTxIndexReady(TController* self, TEvPrivate::TEvSchemaChangeDstAlterTxId::TPtr& ev)
        : TTxBase("TxIndexReadyTxId", self)
        , TxIdEvent(ev)
    {}

    TTxIndexReady(TController* self, TEvPrivate::TEvSchemaChangeDstAlterResult::TPtr& ev)
        : TTxBase("TxIndexReadyResult", self)
        , ResultEvent(ev)
    {}

    TTxType GetTxType() const override {
        return TXTYPE_SCHEMA_CHANGE_REPORT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto key = TxIdEvent
            ? std::make_pair(TxIdEvent->Get()->ReplicationId, TxIdEvent->Get()->TargetId)
            : std::make_pair(ResultEvent->Get()->ReplicationId, ResultEvent->Get()->TargetId);
        const auto sender = TxIdEvent ? TxIdEvent->Sender : ResultEvent->Sender;
        const auto actor = Self->IndexReadyActors.find(key);
        const auto it = Self->IndexBuilds.find(key);
        Replication = Self->Find(key.first);
        auto* target = Replication ? Replication->FindTarget(key.second) : nullptr;
        if (actor == Self->IndexReadyActors.end() || actor->second != sender) {
            return true;
        }

        if (it == Self->IndexBuilds.end() || !target || target->GetDstState() == TReplication::EDstState::Removing) {
            return true;
        }

        const auto& build = it->second;
        if (build.GetPhase() != TBuild::MAKING_READY && build.GetPhase() != TBuild::CANCELLING) {
            return true;
        }

        const auto members = FindBuildTargets(Self->IndexBuilds, *Replication, build, *target);
        for (const auto& memberKey : members) {
            const auto& memberBuild = Self->IndexBuilds.at(memberKey);
            if (memberBuild.GetPhase() != build.GetPhase() || memberBuild.GetReadyTxId() != build.GetReadyTxId()
                || Replication->FindTarget(memberKey.second)->GetDstState() == TReplication::EDstState::Removing)
            {
                return true;
            }
        }

        NIceDb::TNiceDb db(txc.DB);
        if (TxIdEvent) {
            SavedTxId = build.GetReadyTxId() ? build.GetReadyTxId() : TxIdEvent->Get()->TxId;
        } else if (ResultEvent->Get()->DstAlterTxId != build.GetReadyTxId()) {
            return true;
        } else {
            Finished = true;
        }

        if (Finished && !ResultEvent->Get()->IsSuccess()) {
            target->SetDstState(TReplication::EDstState::Error);
            target->SetIssue(ResultEvent->Get()->Error);
            Replication->SetState(TReplication::EState::Error, ResultEvent->Get()->Error);
            db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
                NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue())
            );
            db.Table<Schema::Replications>().Key(key.first).Update(
                NIceDb::TUpdate<Schema::Replications::State>(Replication->GetState()),
                NIceDb::TUpdate<Schema::Replications::Issue>(Replication->GetIssue())
            );
            return true;
        }

        for (const auto& memberKey : members) {
            auto& memberBuild = Self->IndexBuilds.at(memberKey);
            if (TxIdEvent) {
                memberBuild.SetReadyTxId(SavedTxId);
            } else if (memberBuild.GetPhase() == TBuild::CANCELLING) {
                CancelIndexTarget(db, memberKey, memberBuild);
            } else {
                memberBuild.SetPhase(TBuild::READY);
            }
            Self->SaveIndexBuild(db, memberKey, memberBuild);
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (SavedTxId) {
            ctx.Send(TxIdEvent->Sender, new TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved(SavedTxId));
        }

        if (Finished) {
            Self->IndexReadyActors.erase(std::make_pair(ResultEvent->Get()->ReplicationId, ResultEvent->Get()->TargetId));
            Replication->Progress(ctx);
            if (Self->DeferredAlters.contains(Replication->GetId()) && !Self->HasPendingAlter(Replication->GetId())) {
                ctx.Send(ctx.SelfID, new TEvPrivate::TEvResumeDeferredAlter(Replication->GetId()));
            }
        }
    }
};

void TController::RunTxIndexReadyTxId(TEvPrivate::TEvSchemaChangeDstAlterTxId::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxIndexReady(this, ev), ctx);
}

void TController::RunTxIndexReadyResult(TEvPrivate::TEvSchemaChangeDstAlterResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxIndexReady(this, ev), ctx);
}

} // namespace NKikimr::NReplication::NController
