#include "controller_impl.h"
#include "scheme_object_event_handlers.h"
#include "target_scheme_object_events.h"

#include <ydb/core/base/path.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using EAction = TSchemeObjectEventDispatcher::EAction;

class TController::TTxSchemeObjectEventReport: public TTxBase {
    TEvService::TEvSchemeObjectEventReport::TPtr Ev;
    TReplication::TPtr Replication;
    NKikimrSchemeObjectEvents::TEvent Event;
    std::optional<TSchemeObjectEventDispatcher::TDecision> Decision;
    std::optional<std::pair<ui64, ui64>> ResumeBarrier;
    std::optional<ui64> RefreshStream;

    bool PredatesStream(const TString& name) const {
        const auto predates = [&](const auto& change) {
            return change.HasSubscribers() && !IsIn(change.GetSubscribers().GetStreamNames(), name);
        };
        return Event.HasChangefeedCreated() ? predates(Event.GetChangefeedCreated())
            : Event.HasChangefeedAltered() ? predates(Event.GetChangefeedAltered()) : predates(Event.GetChangefeedDropped());
    }

    void BootstrapChangefeed(NIceDb::TNiceDb& db, ui64 tableId, ui64 txId) {
        const auto& record = Ev->Get()->Record;
        const auto worker = TWorkerId::Parse(record.GetWorker());
        const auto key = std::make_pair(worker.ReplicationId(), worker.TargetId());
        const auto& path = Event.GetEntity().GetPath().GetPathId();
        if (!Event.GetProducerId() || path.GetOwnerId() != Event.GetProducerId() || !path.GetLocalId()) {
            Decision->Action = EAction::Fail;
            Decision->Error = "Missing source changefeed identity during bootstrap";
            return;
        }

        auto [it, inserted] = Self->SchemaBarriers.try_emplace(key);
        auto& barrier = it->second;
        if (inserted) {
            barrier.BootstrapTableId = tableId;
            barrier.Phase = ESchemaBarrierPhase::Altering;
            barrier.ObjectEvent = std::make_shared<NKikimrSchemeObjectEvents::TEvent>(Event);
            TRowVersion(Event.GetVersion(), txId).ToProto(barrier.Schema.MutableVersion());
            barrier.Schema.AddChangefeedIds(path.GetLocalId());
            db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                NIceDb::TUpdate<Schema::Targets::BootstrapTableId>(tableId),
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(barrier.Phase)),
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierChange>(barrier.Schema.SerializeAsString()),
                NIceDb::TUpdate<Schema::Targets::ObjectEvent>(Event.SerializeAsString()),
                NIceDb::TUpdate<Schema::Targets::DstAlterTxId>(0));
        } else if (barrier.BootstrapTableId != tableId || !barrier.ObjectEvent
            || barrier.ObjectEvent->GetProducerId() != Event.GetProducerId()
            || barrier.ObjectEvent->GetSeqNo() != Event.GetSeqNo())
        {
            Decision->Action = EAction::Fail;
            Decision->Error = "Conflicting changefeed events during bootstrap";
            return;
        }
        barrier.ObjectReporter.emplace(worker, record.GetOffset());
        ResumeBarrier = key;
    }

    void MatchSchemaBarrier(NIceDb::TNiceDb& db) {
        if (Decision->Action != EAction::Apply) {
            return;
        }

        const bool truncate = Event.HasTableTruncated();
        const bool constraints = Event.HasColumnConstraintsChanged();
        const bool keyExtended = Event.HasPrimaryKeyExtended();
        const bool feed = Event.HasChangefeedCreated() || Event.HasChangefeedAltered() || Event.HasChangefeedDropped();
        const auto txId = truncate ? Event.GetTableTruncated().GetBarrierTxId()
            : constraints ? Event.GetColumnConstraintsChanged().GetBarrierTxId()
            : keyExtended ? Event.GetPrimaryKeyExtended().GetBarrierTxId()
            : Event.HasChangefeedCreated() ? Event.GetChangefeedCreated().GetBarrierTxId()
            : Event.HasChangefeedAltered() ? Event.GetChangefeedAltered().GetBarrierTxId()
            : Event.HasChangefeedDropped() ? Event.GetChangefeedDropped().GetBarrierTxId()
            : Event.HasIndexCreated() ? Event.GetIndexCreated().GetBarrierTxId()
            : Event.GetIndexDropped().GetBarrierTxId();
        if (constraints && !txId) {
            Decision->Action = EAction::Fail;
            Decision->Error = "Column constraints require a table CDC barrier";
            return;
        }

        if (truncate) {
            const auto& path = Event.GetEntity().GetPath();
            if (!txId || !Event.GetVersion() || !Event.GetTableTruncated().GetSourceSchemaVersion()
                || !path.GetCreateTxId() || !path.GetPathId().GetLocalId() || !Event.GetProducerId()
                || path.GetPathId().GetOwnerId() != Event.GetProducerId())
            {
                Decision->Action = EAction::Fail;
                Decision->Error = "Incomplete TRUNCATE event identity";
                return;
            }
        }

        for (auto* table : Replication->GetTargets()) {
            if (table->GetKind() != TReplication::ETargetKind::Table || table->GetDstPath() != Decision->DstPath) {
                continue;
            }

            if (truncate && CanonizePath(table->GetSrcPath()) != CanonizePath(Event.GetEntity().GetPath().GetPath())) {
                Decision->Action = EAction::Fail;
                Decision->Error = "TRUNCATE source path differs from the replication target";
                return;
            }
            if (table->GetDstState() != TReplication::EDstState::Ready || !table->GetStreamSchemaChanges().has_value()) {
                Decision->Action = EAction::Wait;
                return;
            }
            if (feed && txId && !table->GetStreamName().empty() && PredatesStream(table->GetStreamName())) {
                return BootstrapChangefeed(db, table->GetId(), txId);
            }
            if (feed && (!txId || !table->GetStreamSchemaChanges().value())) {
                if (Replication->GetConfig().GetConsistencySettings().HasRow()) {
                    Decision->Action = EAction::Apply;
                    return;
                }
                Decision->Action = EAction::Fail;
                Decision->Error = "Table object change requires a matching CDC schema record";
                return;
            }

            const TRowVersion expected(Event.GetVersion(), txId);
            const auto key = std::make_pair(Replication->GetId(), table->GetId());
            const auto found = txId ? Self->SchemaBarriers.find(key) : Self->SchemaBarriers.end();
            const auto actual = found != Self->SchemaBarriers.end()
                ? TRowVersion::FromProto(found->second.Schema.GetVersion()) : TRowVersion::Min();
            if (!feed && (found == Self->SchemaBarriers.end() || actual < expected)) {
                const auto createdAt = table->GetStreamCreatedAt();
                if (!createdAt || !createdAt->Step || !createdAt->TxId) {
                    Decision->Action = EAction::Wait;
                    if (expected.Step && txId && table->GetStreamSchemaChanges().value()) {
                        Decision->Error = TStringBuilder() << "Waiting for table CDC barrier or changefeed creation timestamp for "
                            << table->GetSrcPath();
                        if (createdAt) {
                            table->SetStreamMetadata(true, std::nullopt);
                            RefreshStream = table->GetId();
                        }
                    } else if (createdAt) {
                        Decision->Action = EAction::Fail;
                        Decision->Error = TStringBuilder() << "Missing source changefeed creation timestamp for " << table->GetSrcPath();
                    }
                    return;
                }
                if (expected.Step && (expected.Step < createdAt->Step || (txId && expected <= *createdAt))) {
                    Decision->Action = EAction::Skip;
                    return;
                }
                if (!txId) {
                    return;
                }
            }
            Decision->Action = EAction::Wait;
            if (!table->GetStreamSchemaChanges().value()) {
                Decision->Action = EAction::Fail;
                Decision->Error = constraints ? "Column constraints require schema records in the table changefeed"
                    : truncate ? "TRUNCATE requires schema records in the table changefeed"
                    : keyExtended ? "Primary key changes require schema records in the table changefeed"
                    : "Index changes require schema records in the table changefeed";
                return;
            }

            if (Replication->HasExactSchemaVersions() && txId
                && (actual < expected || (actual == expected && found != Self->SchemaBarriers.end()
                    && found->second.IsPendingTableDdl())))
            {
                // A single reader cannot pass this event until ACK, even
                // when its own table marker has not arrived yet. Recheck on
                // every retry, as the earlier index comparison may complete
                // after this event was saved or after a controller restart.
                const auto eventsId = TWorkerId::Parse(Ev->Get()->Record.GetWorker());
                const auto* events = Replication->FindTarget(eventsId.TargetId());
                if (events && events->GetWorkers().size() == 1
                    && AnyOf(Self->SchemaBarriers, [&](const auto& item) {
                        const auto& earlier = item.second;
                        return item.first.first == key.first && earlier.NeedsMissingObjectEvent()
                            && earlier.ExclusiveEnd() <= expected;
                    }))
                {
                    Decision->Action = EAction::Fail;
                    Decision->Error = "GLOBAL schema events arrived out of order before an earlier table barrier";
                    if (actual == expected) {
                        Self->FailSchemaBarrier(found->second, key, db, Decision->Error);
                    }
                    return;
                }
            }

            if (found == Self->SchemaBarriers.end() || actual < expected) {
                if (constraints || truncate || keyExtended) {
                    for (const auto wid : table->GetWorkers()) {
                        const auto* worker = Self->Workers.FindPtr(TWorkerId(key.first, key.second, wid));
                        if (worker && worker->HasHeartbeat() && worker->GetHeartbeat() > expected) {
                            Decision->Action = EAction::Fail;
                            Decision->Error = truncate ? "Table changefeed passed TRUNCATE without a CDC barrier"
                                : keyExtended ? "Table changefeed passed the primary key extension without a CDC barrier"
                                : "Table changefeed passed the column constraints event without a CDC barrier";
                            break;
                        }
                    }
                }
                // MOVE can retire the source feed before its TRUNCATE record reaches us.
                // Its DROP and CREATE are behind this event on the same reader. A catalog
                // walk can establish that the old generation is gone without ACKing it early.
                if (truncate && Decision->Action == EAction::Wait && IsSchemaSync(Replication->GetConfig())) {
                    Decision->Action = EAction::RefreshCatalog;
                }
                return;
            }

            auto& barrier = found->second;
            if (feed) {
                const auto& id = Event.GetEntity().GetPath().GetPathId();
                if (actual > expected || barrier.IsDestinationSchemaReady()) {
                    Decision->Action = EAction::Fail;
                    Decision->Error = "Table CDC barrier passed an unacknowledged changefeed event";
                    return;
                }
                if (!Event.GetProducerId() || id.GetOwnerId() != Event.GetProducerId()
                    || !IsIn(barrier.Schema.GetChangefeedIds(), id.GetLocalId()))
                {
                    Decision->Action = EAction::Fail;
                    Decision->Error = "Table CDC barrier cannot apply this scheme object change";
                    return;
                }
            }
            if (constraints && (actual != expected || !barrier.Schema.GetColumnConstraintsChanged())) {
                Decision->Action = EAction::Fail;
                Decision->Error = "Missing matching column constraints marker in the table CDC barrier";
                return;
            }
            if (!feed && !constraints && (actual > expected || barrier.IsDestinationSchemaReady())) {
                Decision->Action = EAction::Skip;
                return;
            }
            if (keyExtended != barrier.Schema.HasPreviousPrimaryKeySize()
                || truncate != barrier.Schema.HasTruncatedTableId()
                || (truncate && (TPathId::FromProto(barrier.Schema.GetTruncatedTableId())
                        != TPathId::FromProto(Event.GetEntity().GetPath().GetPathId())
                    || barrier.Schema.GetSourceSchemaVersion() != Event.GetTableTruncated().GetSourceSchemaVersion()
                    || barrier.Schema.GetColumnConstraintsChanged() || barrier.Schema.ChangefeedIdsSize())))
            {
                Decision->Action = EAction::Fail;
                Decision->Error = "Table CDC barrier does not match the schema event";
                return;
            }
            if ((!feed && !constraints && !truncate && !keyExtended && (!barrier.Schema.HasIndexes() || barrier.Schema.GetColumnConstraintsChanged()
                    || barrier.Schema.ChangefeedIdsSize()))
                || barrier.Phase == ESchemaBarrierPhase::Error
                || (barrier.IsDestinationSchemaReady() && !barrier.ObjectEvent))
            {
                Decision->Action = EAction::Fail;
                Decision->Error = "Table CDC barrier cannot apply the schema event";
                return;
            }
            if (barrier.ObjectEvent && (barrier.ObjectEvent->GetProducerId() != Event.GetProducerId()
                || barrier.ObjectEvent->GetSeqNo() != Event.GetSeqNo()
                || barrier.ObjectEvent->GetChangeCase() != Event.GetChangeCase()))
            {
                Decision->Action = EAction::Fail;
                Decision->Error = "Conflicting schema events for the same table CDC barrier";
                return;
            }
            if (barrier.IsDestinationSchemaReady()) {
                Decision->Action = EAction::Skip;
                return;
            }
            if (!barrier.ObjectEvent) {
                barrier.ObjectEvent = std::make_shared<NKikimrSchemeObjectEvents::TEvent>(Event);
                db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                    NIceDb::TUpdate<Schema::Targets::ObjectEvent>(Event.SerializeAsString()));
            }
            const auto& record = Ev->Get()->Record;
            barrier.ObjectReporter.emplace(TWorkerId::Parse(record.GetWorker()), record.GetOffset());
            barrier.WaitingForIndexEvent = false;
            if (truncate && barrier.Phase == ESchemaBarrierPhase::Collecting && IsSchemaSync(Replication->GetConfig())) {
                // Some partitions can still be missing when the feed is retired.
                Decision->Action = EAction::RefreshCatalog;
                return;
            }
            ResumeBarrier = key;
            return;
        }

        if (truncate) {
            Decision->Action = EAction::Skip;
        } else if (constraints) {
            Decision->Action = EAction::Fail;
            Decision->Error = "Column constraints require a matching table target";
        } else if (keyExtended) {
            Decision->Action = EAction::Fail;
            Decision->Error = "Primary key extension requires a matching table target";
        } else if (feed && Replication->GetConfig().GetConsistencySettings().HasGlobal()) {
            Decision->Action = EAction::Fail;
            Decision->Error = "GLOBAL changefeed event has no matching table target";
        }
    }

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
            if (Event.HasIndexCreated() || Event.HasIndexDropped() || Event.HasColumnConstraintsChanged() || Event.HasTableTruncated()
                || Event.HasPrimaryKeyExtended() || Event.HasChangefeedCreated() || Event.HasChangefeedAltered() || Event.HasChangefeedDropped())
            {
                NIceDb::TNiceDb db(txc.DB);
                MatchSchemaBarrier(db);
                if (Decision->Action != EAction::Fail && (Decision->Error || target->GetIssue())) {
                    target->SetIssue(Decision->Error);
                }
            }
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
            Self->SchemeObjectEventDispatcher.Begin(id, record.GetOffset(), Event, Decision->DstPath, record.GetEvent());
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
            if (ResumeBarrier) {
                Self->StartCollectedSchemaBarrier(*ResumeBarrier, ctx);
            } else if (RefreshStream) {
                if (auto* table = Replication->FindTarget(*RefreshStream)) {
                    table->Progress(ctx);
                }
            }
            return;
        case EAction::Apply:
            return Self->SchemeObjectEventDispatcher.Start(*Replication, id.TargetId(), Event, *Decision,
                {id, Ev->Sender.NodeId(), Self->TabletID(), Self->Executor()->Generation()}, ctx);
        case EAction::Fail:
            if (const auto* target = Replication->FindTarget(id.TargetId())) {
                Self->StopFailedEventsTarget(id.ReplicationId(), *target, ctx);
            }
            return;
        }
    }

}; // TTxSchemeObjectEventReport

class TController::TTxSchemeObjectEventApplied: public TTxBase {
    TEvPrivate::TEvSchemeObjectEventApplied::TPtr Ev;
    TReplication::TPtr Replication;
    std::optional<TSchemeObjectEventDispatcher::TInFlight> InFlight;
    bool RefreshCatalog = false;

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
                    InFlight->SrcPathId, *changed, Ev->Get()->ObservedDirectory);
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

        if (auto& probe = InFlight->TopicProbe) {
            auto& state = Replication->GetSchemaSync();
            const auto* object = state.FindBySrcPath(probe->SrcPath);
            if (Ev->Get()->Status == NKikimrScheme::StatusNotAvailable || !object || object->Kind != probe->Kind
                || object->SrcIdentity != probe->SrcIdentity || object->State != ESchemaObjectState::Active
                || object->MissingCount)
            {
                state.EventProbe = std::move(probe);
                RefreshCatalog = true;
                InFlight.reset();
                return true;
            }
        }

        if (Ev->Get()->Status == NKikimrScheme::StatusNotAvailable) {
            InFlight.reset();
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
        if (RefreshCatalog) {
            Replication->RequestSchemaRound();
            Replication->Progress(ctx);
            return;
        }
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
            Self->StopFailedEventsTarget(Ev->Get()->ReplicationId, *target, ctx);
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
    const auto replication = Find(replicationId);
    for (auto& [key, barrier] : SchemaBarriers) {
        if (key.first == replicationId && (barrier.IsWaitingForChangefeed()
            || (replication && replication->HasExactSchemaVersions() && barrier.NeedsMissingObjectEvent())))
        {
            FailSchemaBarrier(barrier, key, db, error);
        }
    }
}

void TController::StopFailedEventsTarget(ui64 replicationId, const TReplication::ITarget& target, const TActorContext& ctx) {
    for (const auto wid : target.GetWorkers()) {
        const TWorkerId id(replicationId, target.GetId(), wid);
        BootQueue.erase(id);
        if (const auto* worker = Workers.FindPtr(id); worker && worker->HasSession()) {
            StopQueue.emplace(id, worker->GetSession());
        }
    }

    ScheduleProcessQueues();

    for (auto& [key, barrier] : SchemaBarriers) {
        if (key.first != replicationId || barrier.Phase != ESchemaBarrierPhase::Altering
            || barrier.ObjectEvent || barrier.DstAlterTxId || barrier.Schema.HasChecksumCheckpoint())
        {
            continue;
        }
        barrier.WaitingForIndexEvent = false;
        StopSchemaChangeDstAlter(key, ctx);
        StartSchemaChangeDstAlter(key, ctx);
    }
    if (auto replication = Find(replicationId); replication && replication->GetState() == TReplication::EState::Error) {
        replication->Progress(ctx);
        MaybeResumeDeferredAlter(replicationId, ctx);
    }
}

void TController::RunTxSchemeObjectEventReport(TEvService::TEvSchemeObjectEventReport::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSchemeObjectEventReport(this, ev), ctx);
}

void TController::RunTxSchemeObjectEventApplied(TEvPrivate::TEvSchemeObjectEventApplied::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSchemeObjectEventApplied(this, ev), ctx);
}

}
