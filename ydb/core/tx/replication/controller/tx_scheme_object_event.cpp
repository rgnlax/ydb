#include "controller_impl.h"
#include "scheme_object_event_handlers.h"
#include "target_scheme_object_events.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using EAction = TSchemeObjectEventDispatcher::EAction;

class TController::TTxSchemeObjectEventReport: public TTxBase {
    TEvService::TEvSchemeObjectEventReport::TPtr Ev;
    TReplication::TPtr Replication;
    NKikimrSchemeObjectEvents::TEvent Event;
    std::optional<TSchemeObjectEventDispatcher::TDecision> Decision;

public:
    explicit TTxSchemeObjectEventReport(TController* self, TEvService::TEvSchemeObjectEventReport::TPtr& ev)
        : TTxBase("TxSchemeObjectEventReport", self)
        , Ev(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_SCHEME_OBJECT_EVENT_REPORT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        const auto& record = Ev->Get()->Record;
        const auto id = TWorkerId::Parse(record.GetWorker());

        Replication = Self->Find(id.ReplicationId());
        auto* target = Replication ? Replication->FindTarget(id.TargetId()) : nullptr;
        if (!target || target->GetKind() != TReplication::ETargetKind::SchemeObjectEvents
            || target->GetDstState() != TReplication::EDstState::Ready)
        {
            YDB_LOG_WARN_CTX(ctx, "Ignore scheme object event report",
                {"worker", id});
            return true;
        }

        if (Event.ParseFromString(record.GetEvent())) {
            Decision = Self->SchemeObjectEventDispatcher.Decide(*Replication, id.TargetId(), Event);
        } else {
            Decision = TSchemeObjectEventDispatcher::TDecision{.Action = EAction::Fail, .Error = TStringBuilder()
                << "Cannot parse scheme object event at offset " << record.GetOffset()};
        }

        YDB_LOG_DEBUG_CTX(ctx, "Scheme object event",
            {"worker", id},
            {"offset", record.GetOffset()},
            {"producerId", Event.GetProducerId()},
            {"seqNo", Event.GetSeqNo()},
            {"action", static_cast<ui32>(Decision->Action)},
            {"dstPath", Decision->DstPath});

        NIceDb::TNiceDb db(txc.DB);
        switch (Decision->Action) {
        case EAction::Acknowledge:
        case EAction::Wait:
        case EAction::RefreshCatalog:
            break;
        case EAction::Skip:
            if (const auto& changed = Decision->ChangedPathId) {
                Self->SchemeObjectEventDispatcher.SavePath(db, id, Event.GetProducerId(),
                    Event.GetEntity().GetPath().GetPathId().GetLocalId(), *changed);
            }
            Self->SchemeObjectEventDispatcher.PersistApplied(db, id.ReplicationId(), id.TargetId(),
                Event.GetProducerId(), Event.GetSeqNo());
            break;
        case EAction::Apply:
            Self->SchemeObjectEventDispatcher.Begin(id, record.GetOffset(), Event, Decision->DstPath);
            break;
        case EAction::Fail:
            Self->FailSchemeObjectEventsTarget(db, id.ReplicationId(), *target, Decision->Error);
            break;
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        if (!Decision) {
            return;
        }

        const auto& record = Ev->Get()->Record;
        const auto id = TWorkerId::Parse(record.GetWorker());
        switch (Decision->Action) {
        case EAction::RefreshCatalog:
            Replication->RequestSchemaRound();
            Replication->Progress(ctx);
            return;
        case EAction::Acknowledge:
        case EAction::Skip:
            return Self->SendSchemeObjectEventResult(id, record.GetOffset(), ctx);
        case EAction::Wait:
            return;
        case EAction::Apply:
            return Self->SchemeObjectEventDispatcher.Start(*Replication, id.TargetId(), Event, *Decision, ctx);
        case EAction::Fail:
            if (const auto* target = Replication->FindTarget(id.TargetId())) {
                Self->StopTargetWorkers(id.ReplicationId(), *target);
            }
            return;
        }
    }

}; // TTxSchemeObjectEventReport

class TController::TTxSchemeObjectEventApplied: public TTxBase {
    TEvPrivate::TEvSchemeObjectEventApplied::TPtr Ev;
    TReplication::TPtr Replication;
    std::optional<TSchemeObjectEventDispatcher::TInFlight> InFlight;

public:
    explicit TTxSchemeObjectEventApplied(TController* self, TEvPrivate::TEvSchemeObjectEventApplied::TPtr& ev)
        : TTxBase("TxSchemeObjectEventApplied", self)
        , Ev(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_SCHEME_OBJECT_EVENT_APPLIED;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"ev", Ev->Get()->ToString()});

        const auto rid = Ev->Get()->ReplicationId;
        const auto tid = Ev->Get()->TargetId;
        InFlight = Self->SchemeObjectEventDispatcher.Finish(rid, tid, Ev->Sender);
        Replication = Self->Find(rid);
        auto* target = Replication ? Replication->FindTarget(tid) : nullptr;
        if (!InFlight || !target) {
            InFlight.reset();
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        if (Ev->Get()->IsSuccess()) {
            if (const auto& changed = Ev->Get()->ChangedPathId) {
                Self->SchemeObjectEventDispatcher.SavePath(db, InFlight->Worker, InFlight->ProducerId,
                    InFlight->SrcPathId, *changed);
                if (auto& table = InFlight->ColumnTable; table && *changed) {
                    table->DstPathId = *changed;
                    using TPaths = Schema::SchemeObjectEventPaths;
                    db.Table<TPaths>().Key(rid, tid, InFlight->ProducerId, InFlight->SrcPathId).Update(
                        NIceDb::TUpdate<TPaths::ColumnCreateTxId>(table->CreateTxId),
                        NIceDb::TUpdate<TPaths::ColumnSrcPath>(table->SrcPath),
                        NIceDb::TUpdate<TPaths::ColumnDstPath>(table->DstPath));
                }
            }
            Self->SchemeObjectEventDispatcher.PersistApplied(db, rid, tid, InFlight->ProducerId, InFlight->SeqNo);
            return true;
        }

        Self->FailSchemeObjectEventsTarget(db, rid, *target, TStringBuilder()
            << "Cannot apply scheme object event from producer " << InFlight->ProducerId
            << " with seqNo " << InFlight->SeqNo << " to `" << InFlight->DstPath << "`"
            << ": " << NKikimrScheme::EStatus_Name(Ev->Get()->Status)
            << ", " << Ev->Get()->Error);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        if (!InFlight) {
            return;
        }

        if (Ev->Get()->IsSuccess()) {
            if (InFlight->AlteredColumnTable || (InFlight->ColumnTable && Ev->Get()->ChangedPathId)) {
                if (auto* events = dynamic_cast<TTargetSchemeObjectEvents*>(Replication->FindTarget(Ev->Get()->TargetId))) {
                    if (InFlight->AlteredColumnTable) {
                        events->InvalidateColumnReplica(InFlight->AlteredColumnTable);
                    } else {
                        events->SetColumnReplica(std::move(*InFlight->ColumnTable));
                    }
                    events->Progress(ctx);
                }
            }
            return Self->SendSchemeObjectEventResult(InFlight->Worker, InFlight->Offset, ctx);
        }

        if (const auto* target = Replication->FindTarget(Ev->Get()->TargetId)) {
            Self->StopTargetWorkers(Ev->Get()->ReplicationId, *target);
        }
    }

}; // TTxSchemeObjectEventApplied

class TController::TTxColumnSession: public TTxBase {
    using ESessionAction = TEvPrivate::TEvColumnSession::EAction;

    TEvPrivate::TEvColumnSession::TPtr Ev;
    TReplication::TPtr Replication;
    bool Accepted = false;

public:
    TTxColumnSession(TController* self, TEvPrivate::TEvColumnSession::TPtr& ev)
        : TTxBase("TxColumnSession", self)
        , Ev(ev)
    {}

    TTxType GetTxType() const override {
        return TXTYPE_SCHEME_OBJECT_EVENT_APPLIED;
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto& update = *Ev->Get();
        Replication = Self->Find(update.ReplicationId);
        auto* target = Replication ? dynamic_cast<TTargetSchemeObjectEvents*>(Replication->FindTarget(update.TargetId)) : nullptr;
        if (!target) {
            return true;
        }

        using TPaths = Schema::SchemeObjectEventPaths;
        NIceDb::TNiceDb db(txc.DB);
        auto key = db.Table<TPaths>().Key(update.ReplicationId, update.TargetId, update.Source.OwnerId, update.Source.LocalPathId);
        auto path = key.Select<TPaths::ColumnCreateTxId>();
        if (!path.IsReady()) {
            return false;
        }
        if (path.EndOfSet() || !path.HaveValue<TPaths::ColumnCreateTxId>()) {
            return true;
        }
        Accepted = target->UpdateColumnSession(update, Ev->Sender);
        if (Accepted && update.Action != ESessionAction::Restart) {
            key.Update<TPaths::ColumnSessionId>(update.Action == ESessionAction::Attach ? update.SessionId : TString());
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (!Accepted) {
            return;
        }
        if (Ev->Get()->Action == ESessionAction::Attach) {
            ctx.Send(Ev->Sender, new TEvPrivate::TEvColumnSessionSaved(), 0, Ev->Cookie);
        } else if (auto* target = Replication->FindTarget(Ev->Get()->TargetId)) {
            target->Progress(ctx);
        }
    }
};

void TController::Handle(TEvPrivate::TEvColumnSession::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxColumnSession(this, ev), ctx);
}

void TController::Handle(TEvService::TEvSchemeObjectEventReport::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    const auto nodeId = ev->Sender.NodeId();
    if (!Sessions.contains(nodeId)) {
        return;
    }

    const auto id = TWorkerId::Parse(ev->Get()->Record.GetWorker());
    if (!Sessions[nodeId].HasWorker(id) || !IsValidWorker(id)) {
        YDB_LOG_WARN_CTX(ctx, "Ignore scheme object event report from unknown worker",
            {"worker", id});
        return;
    }

    RunTxSchemeObjectEventReport(ev, ctx);
}

void TController::Handle(TEvPrivate::TEvSchemeObjectEventApplied::TPtr& ev, const TActorContext& ctx) {
    RunTxSchemeObjectEventApplied(ev, ctx);
}

void TController::SendSchemeObjectEventResult(const TWorkerId& id, ui64 offset, const TActorContext& ctx) {
    const auto worker = Workers.find(id);
    if (worker == Workers.end() || !worker->second.HasSession()) {
        return;
    }

    auto ev = MakeHolder<TEvService::TEvSchemeObjectEventResult>();
    id.Serialize(*ev->Record.MutableWorker());
    auto& controller = *ev->Record.MutableController();
    controller.SetTabletId(TabletID());
    controller.SetGeneration(Executor()->Generation());
    ev->Record.SetOffset(offset);

    ctx.Send(MakeReplicationServiceId(worker->second.GetSession()), ev.Release());
}

void TController::FailSchemeObjectEventsTarget(NIceDb::TNiceDb& db, ui64 replicationId, TReplication::ITarget& target,
        const TString& error)
{
    YDB_LOG_ERROR("Scheme object events target failed",
        {"rid", replicationId},
        {"tid", target.GetId()},
        {"error", error});

    SchemeObjectEventDispatcher.Cancel(replicationId, target.GetId());
    target.SetDstState(TReplication::EDstState::Error);
    target.SetIssue(error);
    db.Table<Schema::Targets>().Key(replicationId, target.GetId()).Update(
        NIceDb::TUpdate<Schema::Targets::DstState>(target.GetDstState()),
        NIceDb::TUpdate<Schema::Targets::Issue>(target.GetIssue()));
}

void TController::StopTargetWorkers(ui64 replicationId, const TReplication::ITarget& target) {
    for (const auto wid : target.GetWorkers()) {
        const TWorkerId id(replicationId, target.GetId(), wid);
        BootQueue.erase(id);
        if (const auto* worker = Workers.FindPtr(id); worker && worker->HasSession()) {
            StopQueue.emplace(id, worker->GetSession());
        }
    }

    ScheduleProcessQueues();
}

void TController::RunTxSchemeObjectEventReport(TEvService::TEvSchemeObjectEventReport::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSchemeObjectEventReport(this, ev), ctx);
}

void TController::RunTxSchemeObjectEventApplied(TEvPrivate::TEvSchemeObjectEventApplied::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSchemeObjectEventApplied(this, ev), ctx);
}

}
