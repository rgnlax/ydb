#include "controller_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

void TController::FailStreamGeneration(NIceDb::TNiceDb& db, TReplication& replication,
        TReplication::ITarget& target, const TString& reason)
{
    const auto rid = replication.GetId();
    target.SetDstState(TReplication::EDstState::Error);
    target.SetIssue(TStringBuilder() << "Cannot verify the original replication changefeed generation for "
        << target.GetStreamPath() << ": " << reason);
    SetReplicationError(replication, target);
    DeferredAlters.erase(rid);
    db.Table<Schema::Targets>().Key(rid, target.GetId()).Update(
        NIceDb::TUpdate<Schema::Targets::DstState>(target.GetDstState()),
        NIceDb::TUpdate<Schema::Targets::Issue>(target.GetIssue()));
    db.Table<Schema::Replications>().Key(rid).Update(
        NIceDb::TUpdate<Schema::Replications::DeferredAlter>(false),
        NIceDb::TUpdate<Schema::Replications::State>(replication.GetState()),
        NIceDb::TUpdate<Schema::Replications::Issue>(replication.GetIssue()));
}

class TController::TTxCreateStreamResult: public TTxBase {
    TEvPrivate::TEvCreateStreamResult::TPtr Ev;
    TReplication::TPtr Replication;

public:
    explicit TTxCreateStreamResult(TController* self, TEvPrivate::TEvCreateStreamResult::TPtr& ev)
        : TTxBase("TxCreateStreamResult", self)
        , Ev(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_CREATE_STREAM_RESULT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"ev", Ev->Get()->ToString()});

        const auto rid = Ev->Get()->ReplicationId;
        const auto tid = Ev->Get()->TargetId;

        Replication = Self->Find(rid);
        if (!Replication) {
            YDB_LOG_WARN_CTX(ctx, "Unknown replication",
                {"rid", rid});
            return true;
        }

        auto* target = Replication->FindTarget(tid);
        if (!target) {
            YDB_LOG_WARN_CTX(ctx, "Unknown target",
                {"rid", rid},
                {"tid", tid});
            return true;
        }

        // State alone cannot distinguish a creator replaced by ALTER from its
        // successor, including a read-only legacy capability discovery.
        if (!target->IsExpectedStreamCreator(Ev->Sender)) {
            YDB_LOG_DEBUG_CTX(ctx, "Ignore obsolete stream creator",
                {"rid", rid},
                {"tid", tid},
                {"sender", Ev->Sender});
            Replication.Reset();
            return true;
        }

        const bool discoveringMetadata = target->GetStreamState() == TReplication::EStreamState::Ready
            && (target->GetKind() == TReplication::ETargetKind::Table || target->GetKind() == TReplication::ETargetKind::IndexTable)
            && !target->GetStreamCreatedAt();
        const bool recoveringDrain = discoveringMetadata && Replication->DrainsGlobalWrites()
            && Replication->GetState() == TReplication::EState::Ready && Self->DeferredAlters.contains(rid);
        if (Replication->GetDesiredState() == TReplication::EState::Done && !recoveringDrain) {
            const auto* object = Self->FindSchemaObject(*Replication, *target);
            if (object && object->TargetId && object->State != ESchemaObjectState::Active
                && target->GetStreamState() == TReplication::EStreamState::Creating)
            {
                // A schema-sync removal skipped this create and a deferred DONE waits for it.
                target->SetStreamState(Ev->Get()->IsSuccess()
                    ? TReplication::EStreamState::Ready
                    : TReplication::EStreamState::Error);
                NIceDb::TNiceDb db(txc.DB);
                db.Table<Schema::SrcStreams>().Key(rid, tid).Update<Schema::SrcStreams::State>(target->GetStreamState());
                Self->ResumeSchemaObjectRemoval(db, *Replication, *target);
                YDB_LOG_NOTICE_CTX(ctx, "Stream creation result after DONE request resumes a removal",
                    {"rid", rid},
                    {"tid", tid},
                    {"state", target->GetStreamState()});
                return true;
            }
            // The source request may have committed before its creator stopped.
            // Preserve its cleanup metadata without reviving setup or failing DONE.
            YDB_LOG_DEBUG_CTX(ctx, "Ignore stream creation result after DONE request",
                {"rid", rid},
                {"tid", tid});
            Replication.Reset();
            return true;
        }

        const auto build = Self->IndexBuilds.find({rid, tid});
        if (build != Self->IndexBuilds.end() && Self->IsCancelledIndexBuild(build->second)) {
            YDB_LOG_DEBUG_CTX(ctx, "Ignore stream creation result for cancelled index build",
                {"rid", rid}, {"tid", tid});
            Replication.Reset();
            return true;
        }

        if (target->GetStreamState() != TReplication::EStreamState::Creating && !discoveringMetadata) {
            YDB_LOG_WARN_CTX(ctx, "Stream state mismatch",
                {"rid", rid},
                {"tid", tid},
                {"state", target->GetStreamState()});
            return true;
        }

        if (!Ev->Get()->IsSuccess() && discoveringMetadata
            && (target->GetKind() == TReplication::ETargetKind::IndexTable || recoveringDrain))
        {
            const auto& status = Ev->Get()->Status;
            NIceDb::TNiceDb db(txc.DB);
            Self->FailStreamGeneration(db, *Replication, *target,
                TStringBuilder() << status.GetStatus() << ", " << status.GetIssues().ToOneLineString());
            return true;
        }

        if (Ev->Get()->IsSuccess()) {
            target->SetStreamState(TReplication::EStreamState::Ready);
            target->SetStreamMetadata(Ev->Get()->SchemaChanges, Ev->Get()->CreatedAt);

            YDB_LOG_NOTICE_CTX(ctx, "Stream ready",
                {"rid", rid},
                {"tid", tid});
        } else {
            const auto& status = Ev->Get()->Status;

            target->SetStreamState(TReplication::EStreamState::Error);
            target->SetIssue(TStringBuilder() << "Create stream error"
                << ": " << status.GetStatus()
                << ", " << status.GetIssues().ToOneLineString());

            if (target->GetKind() == TReplication::ETargetKind::SchemeObjectEvents) {
                NIceDb::TNiceDb db(txc.DB);
                db.Table<Schema::SrcStreams>().Key(rid, tid).Update<Schema::SrcStreams::State>(target->GetStreamState());
                const TString issue = target->GetIssue();
                Self->FailSchemeObjectEventsTarget(db, rid, *target, issue);
                return true;
            }

            if (auto* object = Self->FindSchemaObject(*Replication, *target)) {
                NIceDb::TNiceDb db(txc.DB);
                db.Table<Schema::SrcStreams>().Key(rid, tid).Update<Schema::SrcStreams::State>(target->GetStreamState());
                db.Table<Schema::Targets>().Key(rid, tid).Update<Schema::Targets::Issue>(target->GetIssue());
                Self->BlockSchemaObject(db, *Replication, object->Id, target->GetIssue(), ctx.Now());
                YDB_LOG_ERROR_CTX(ctx, "Create stream error, schema object blocked",
                    {"rid", rid}, {"tid", tid}, {"srcPath", object->SrcPath});
                return true;
            }

            Self->SetReplicationError(*Replication, *target);

            YDB_LOG_ERROR_CTX(ctx, "Create stream error",
                {"rid", rid},
                {"tid", tid},
                {"status", status.GetStatus()},
                {"issue", status.GetIssues().ToOneLineString()});
        }

        NIceDb::TNiceDb db(txc.DB);
        const auto createdAt = target->GetStreamCreatedAt().value_or(TRowVersion::Min());
        db.Table<Schema::SrcStreams>().Key(rid, tid).Update(
            NIceDb::TUpdate<Schema::SrcStreams::State>(target->GetStreamState()),
            NIceDb::TUpdate<Schema::SrcStreams::SchemaChanges>(target->GetStreamSchemaChanges().value_or(false)),
            NIceDb::TUpdate<Schema::SrcStreams::CreateStep>(createdAt.Step),
            NIceDb::TUpdate<Schema::SrcStreams::CreateTxId>(createdAt.TxId)
        );
        db.Table<Schema::Targets>().Key(rid, tid).Update<Schema::Targets::Issue>(target->GetIssue());
        db.Table<Schema::Replications>().Key(rid).Update(
            NIceDb::TUpdate<Schema::Replications::State>(Replication->GetState()),
            NIceDb::TUpdate<Schema::Replications::Issue>(Replication->GetIssue())
        );
        Self->ResumeSchemaObjectRemoval(db, *Replication, *target);

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        if (Replication) {
            const auto* target = Replication->FindTarget(Ev->Get()->TargetId);
            if (target && target->GetKind() == TReplication::ETargetKind::SchemeObjectEvents
                && target->GetDstState() == TReplication::EDstState::Error)
            {
                Self->StopFailedEventsTarget(Replication->GetId(), *target, ctx);
            } else if (target && target->GetDstState() == TReplication::EDstState::Error
                && Replication->GetState() == TReplication::EState::Error)
            {
                Self->StopWorkersForMismatch(Replication->GetId(), ctx);
            }
            Replication->Progress(ctx);
            Self->ProgressIndexRetirements(ctx);
        }
        Self->MaybeResumeDeferredAlter(Ev->Get()->ReplicationId, ctx);
    }

}; // TTxCreateStreamResult

void TController::RunTxCreateStreamResult(TEvPrivate::TEvCreateStreamResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxCreateStreamResult(this, ev), ctx);
}

}
