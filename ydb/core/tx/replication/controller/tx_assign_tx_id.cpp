#include "controller_impl.h"

#include <ydb/core/base/appdata.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

constexpr const char* ExactVersionLimitError =
    "Exact GLOBAL replication exceeded MaxExactGlobalWriteVersions before reaching a common resolved timestamp";

void PersistAssignedTxIds(NIceDb::TNiceDb& db, const TGlobalWriteTxsDiff& changes) {
    using Schema = TControllerSchema;
    for (const auto& version : changes.Deleted) {
        db.Table<Schema::TxIds>().Key(version.Step, version.TxId).Delete();
    }
    for (const auto& [range, writeTxId] : changes.Inserted) {
        db.Table<Schema::TxIds>().Key(range.To.Step, range.To.TxId).Update(
            NIceDb::TUpdate<Schema::TxIds::WriteTxId>(writeTxId),
            NIceDb::TUpdate<Schema::TxIds::FromVersionStep>(range.From.Step),
            NIceDb::TUpdate<Schema::TxIds::FromVersionTxId>(range.From.TxId)
        );
    }
}

TRowVersion FindAlreadyCommittedVersion(
    const TMap<ui64, TRowVersion>& committedVersions,
    const TReplication::TPtr& replication)
{
    return replication
        ? committedVersions.Value(replication->GetId(), TRowVersion::Min())
        : TRowVersion::Min();
}

}

bool TController::DiscardOrphanedWrites(NIceDb::TNiceDb& db, const TReplication& replication) {
    if (CommittingTxId || Replications.size() != 1 || !replication.HasGlobalCatalog() || replication.HasTableTargets()) {
        return false;
    }

    // The last destination has been dropped. There are no writes to commit and
    // no data workers to report a quorum. Do not advance the committed frontier.
    PendingTxId.clear();
    GlobalWriteTxs.DiscardAssignments();
    SaveGlobalWriteTxs(db);
    TabletCounters->Simple()[COUNTER_PENDING_VERSIONS] = 0;
    TabletCounters->Simple()[COUNTER_ASSIGNED_TX_IDS] = 0;
    return true;
}

TString TController::QueueExactWriteTxIds(
    const TEvService::TEvGetTxId::TPtr& request, const TWorkerId& worker, const TRowVersion& from)
{
    // Reserve the entire global part of a batch before opening its first
    // transaction. The common queue retains unallocated ends across refills.
    const auto replication = Find(worker.ReplicationId());
    const bool draining = replication && replication->DrainsGlobalWrites();
    TSet<TRowVersion> ends;
    for (const auto& version : request->Get()->Record.GetVersions()) {
        const auto source = TRowVersion::FromProto(version);
        if (source < from || (draining && source.Step >= replication->GetDoneDrainStep())) {
            continue;
        }
        if (source.IsMax()) {
            return "Invalid maximum source version";
        }
        ends.insert(source.Next());
    }

    if (ends.empty()) {
        return {};
    }
    if (!GlobalWriteTxs.CanReserveExactVersions(AppData()->ReplicationConfig.GetMaxExactGlobalWriteVersions(), PendingTxId, ends)) {
        return ExactVersionLimitError;
    }
    for (const auto& end : ends) {
        PendingTxId[end].emplace(request->Sender.NodeId(), request->Cookie, worker);
    }
    return {};
}

class TController::TTxAssignTxId: public TTxBase {
    THashMap<TWriteTxRequester, THolder<TEvService::TEvTxIdResult>> Result;
    bool TxIdsExhausted = false;
    size_t AllocatedTxIdsAfterExecute = 0;
    ui64 CommitIntervalMs = 0;
    bool Exact = false;
    ui64 WaitingForCommit = 0;

    void Reply(const TVector<ui64>& pendingWriteTxIds) {
        auto it = Self->PendingTxId.begin();
        for (const auto writeTxId : pendingWriteTxIds) {
            Y_ABORT_UNLESS(it != Self->PendingTxId.end());

            for (const auto& requester : it->second) {
                auto& ev = Result[requester];
                if (!ev) {
                    ev.Reset(new TEvService::TEvTxIdResult(Self->TabletID(), Self->Executor()->Generation()));
                }

                auto& item = *ev->Record.AddVersionTxIds();
                it->first.ToProto(item.MutableVersion());
                if (Exact) {
                    std::get<2>(requester).Serialize(*ev->Record.MutableWorker());
                    it->first.Prev().ToProto(item.MutableBegin());
                } else if (CommitIntervalMs) {
                    TRowVersion(it->first.Step - CommitIntervalMs, 0).ToProto(item.MutableBegin());
                }
                item.SetTxId(writeTxId);
            }

            Self->PendingTxId.erase(it++);
        }
    }

    bool ShouldAssignAgain() const {
        if (!Self->PendingTxId) {
            return false;
        }
        if (WaitingForCommit) {
            return Self->CommittingTxId != WaitingForCommit;
        }
        if (!TxIdsExhausted) {
            return true;
        }
        return Self->AllocatedTxIds->Count() > AllocatedTxIdsAfterExecute;
    }

public:
    explicit TTxAssignTxId(TController* self)
        : TTxBase("TxAssignTxId", self)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_ASSIGN_TX_ID;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"pending", Self->PendingTxId.size()},
            {"assigned", Self->GlobalWriteTxs.GetAssignedTxIds().size()},
            {"allocated", Self->AllocatedTxIds->Count()});

        const auto replication = Self->GetSingle();
        if (replication && Self->ReplicationsWithSourceOffsetMismatch.contains(replication->GetId())) {
            Self->PendingTxId.clear();
            return true;
        }
        if (replication && AppData()->FeatureFlags.GetEnableCdcKeyRangePartitioning()) {
            CommitIntervalMs = replication->GetConfig().GetConsistencySettings()
                .GetGlobal().GetCommitIntervalMilliSeconds();
        }

        const auto alreadyCommittedVersion = FindAlreadyCommittedVersion(Self->CommittedVersions, replication);

        NIceDb::TNiceDb db(txc.DB);
        if (replication && Self->DiscardOrphanedWrites(db, *replication)) {
            return true;
        }
        Exact = replication && replication->HasExactSchemaVersions();
        TWriteTxAssignment assignment;
        if (Exact) {
            // The configured limit may have changed since admission.
            const auto limit = AppData()->ReplicationConfig.GetMaxExactGlobalWriteVersions();
            if (!Self->GlobalWriteTxs.CanReserveExactVersions(limit, Self->PendingTxId)) {
                for (const auto& [_, requesters] : Self->PendingTxId) {
                    for (const auto& requester : requesters) {
                        auto& reply = Result[requester];
                        if (!reply) {
                            reply.Reset(new TEvService::TEvTxIdResult(Self->TabletID(), Self->Executor()->Generation()));
                            std::get<2>(requester).Serialize(*reply->Record.MutableWorker());
                            reply->Record.SetError(ExactVersionLimitError);
                        }
                    }
                }
                Self->PendingTxId.clear();
                return true;
            }
            for (const auto& [end, _] : Self->PendingTxId) {
                const auto tx = Self->GlobalWriteTxs.AssignExactWriteTx(end, Self->CommittingTxId);
                if (!tx) {
                    if (Self->GlobalWriteTxs.GetAssignedTxIds().contains(end)) {
                        WaitingForCommit = Self->CommittingTxId;
                    } else {
                        assignment.StopReason = EWriteTxAssignStop::TxIdsExhausted;
                    }
                    break;
                }
                assignment.PendingWriteTxIds.push_back(tx->WriteTxId);
            }
        } else {
            assignment = Self->GlobalWriteTxs.AssignTableWriteTxs(
                Self->PendingTxId, Self->IndexBuilds, Self->CommittingTxId, alreadyCommittedVersion);
        }
        Self->SaveGlobalWriteTxs(db);
        Reply(assignment.PendingWriteTxIds);

        switch (assignment.StopReason) {
        case EWriteTxAssignStop::TooManyOpenTxIds:
            Self->TabletCounters->Cumulative()[COUNTER_TOO_MANY_OPEN_TX_IDS] += 1;
            break;
        case EWriteTxAssignStop::TxIdsExhausted:
            Self->TabletCounters->Cumulative()[COUNTER_TX_IDS_EXHAUSTED] += 1;
            break;
        case EWriteTxAssignStop::None:
            break;
        }
        TxIdsExhausted = !Self->PendingTxId.empty() && !WaitingForCommit;
        AllocatedTxIdsAfterExecute = Self->AllocatedTxIds->Count();
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete",
            {"pending", Self->PendingTxId.size()},
            {"assigned", Self->GlobalWriteTxs.GetAssignedTxIds().size()},
            {"allocated", Self->AllocatedTxIds->Count()},
            {"exhausted", TxIdsExhausted});

        Self->TabletCounters->Simple()[COUNTER_PENDING_VERSIONS] = Self->PendingTxId.size();
        Self->TabletCounters->Simple()[COUNTER_ALLOCATED_TX_IDS] = Self->AllocatedTxIds->Count();
        Self->TabletCounters->Simple()[COUNTER_ASSIGNED_TX_IDS] = Self->GlobalWriteTxs.GetAssignedTxIds().size();

        if (Self->ReplicationsWithSourceOffsetMismatch.empty()) {
            for (auto& [requester, ev] : Result) {
                const auto& [nodeId, cookie, id] = requester;
                if (Exact && !Self->HasWorkerSession(id, nodeId)) {
                    continue;
                }
                ctx.Send(MakeReplicationServiceId(nodeId), std::move(ev), 0, cookie);
            }
        }

        Self->AllocateTxIds(ctx);
        if (!Result.empty() && (Exact || !Self->DeferredAlters.empty())) {
            Self->RunTxHeartbeat(ctx);
        }

        if (ShouldAssignAgain()) {
            Self->Execute(new TTxAssignTxId(Self), ctx);
        } else {
            Self->AssignTxIdInFlight = false;
        }
    }

}; // TTxAssignTxId

void TController::AllocateTxIds(const TActorContext& ctx) {
    const auto replication = GetSingle();
    if (replication && ReplicationsWithSourceOffsetMismatch.contains(replication->GetId())) {
        return;
    }
    if (AllocateTxIdInFlight || !AllocatedTxIds->NeedsRefill()) {
        return;
    }

    AllocateTxIdInFlight = true;
    const auto count = replication && replication->HasExactSchemaVersions() ? 128 : MaxOpenTxIds;
    ctx.Send(TxAllocatorClient, new TEvTxAllocatorClient::TEvAllocate(count));
}

void TController::SaveGlobalWriteTxs(NIceDb::TNiceDb& db) {
    PersistAssignedTxIds(db, GlobalWriteTxs.ExtractChanges());
}

void TController::RunTxAssignTxId(const TActorContext& ctx) {
    if (!AssignTxIdInFlight) {
        AssignTxIdInFlight = true;
        Execute(new TTxAssignTxId(this), ctx);
    }
}

void TController::Handle(TEvTxAllocatorClient::TEvAllocateResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    AllocatedTxIds->Add(ev->Get()->TxIds);
    AllocateTxIdInFlight = false;

    TabletCounters->Simple()[COUNTER_ALLOCATED_TX_IDS] = AllocatedTxIds->Count();
    RunTxAssignTxId(ctx);
    RunTxIndexBuild(ctx);
}

}
