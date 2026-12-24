#include "tablet_impl.h"

#include <util/generic/algorithm.h>

#include <algorithm>

namespace NKikimr::NDdlGateway {

using namespace NActors;
using NKikimrScheme::TEvTxEventsBatch;

namespace {

THolder<NSchemeShard::TEvSchemeShard::TEvTxEventsBatch> MakeTxEventsBatch(
    TEvTxEventsBatch::EStatus status,
    const NSchemeShard::TTxEventLog& txEventLog)
{
    auto batch = MakeHolder<NSchemeShard::TEvSchemeShard::TEvTxEventsBatch>();
    batch->Record.SetStatus(status);
    batch->Record.SetStartSeqNo(txEventLog.GetStartSeqNo());
    batch->Record.SetEndSeqNo(txEventLog.GetEndSeqNo());
    return batch;
}

}

class TDdlGateway::TTxReadTxEvents final : public NTabletFlatExecutor::TTransactionBase<TDdlGateway> {
public:
    TTxReadTxEvents(TDdlGateway* self, ui64 schemeShardId, TEvReadTxEvents::TPtr ev)
        : TTransactionBase(self)
        , SchemeShardId(schemeShardId)
        , Event(std::move(ev))
    {
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        auto& txEventLog = Self->SchemeShardIdToJournal.at(SchemeShardId).TxEventLog;
        const auto settings = Self->JournalControls.GetSettings();
        const auto& request = Event->Get()->Record;
        const ui64 confirmedSeqNo = request.GetConfirmedSeqNo();
        const ui64 fromSeqNo = request.GetFromSeqNo() > 0
            ? request.GetFromSeqNo()
            : std::max(txEventLog.GetStartSeqNo(), confirmedSeqNo + 1);

        const bool needsResync = txEventLog.IsOverflowed()
            || (txEventLog.IsResyncRequired() && !request.GetResyncCompleted())
            || fromSeqNo < txEventLog.GetStartSeqNo()
            || fromSeqNo > txEventLog.GetEndSeqNo()
            || fromSeqNo <= confirmedSeqNo;
        const bool shouldWait = !needsResync && fromSeqNo == txEventLog.GetEndSeqNo();

        NIceDb::TNiceDb db(txc.DB);
        const auto confirmed = Self->JournalRepository.LoadConfirmedBytes(db, SchemeShardId, confirmedSeqNo);
        NSchemeShard::TReadEventBatchResult batch{.Ready = true, .Events = {}};
        if (!needsResync && !shouldWait) {
            const ui64 batchSize = request.GetMaxBatchSize() > 0
                ? std::min(request.GetMaxBatchSize(), settings.MaxBatchSize)
                : settings.MaxBatchSize;
            batch = Self->JournalRepository.ReadEventBatch(
                db, SchemeShardId, fromSeqNo, batchSize, settings.MaxBatchBytes);
        }
        if (!confirmed.Ready || !batch.Ready) {
            return false;
        }

        txEventLog.Activate();
        if (txEventLog.IsOverflowed()) {
            txEventLog.ReopenAfterOverflow();
        } else {
            if (!needsResync) {
                txEventLog.CompleteResync();
            } else if (fromSeqNo > txEventLog.GetEndSeqNo()) {
                txEventLog.RequireResync();
            }
            txEventLog.ConfirmSentUpTo(confirmedSeqNo, confirmed.ConfirmedBytes, settings);
        }
        Self->JournalRepository.SaveLogChanges(db, SchemeShardId, txEventLog);
        if (needsResync) {
            txEventLog.ReportResyncPosition();
        }

        if (!shouldWait) {
            Batch = MakeTxEventsBatch(
                needsResync ? TEvTxEventsBatch::STATUS_RESYNC_REQUIRED : TEvTxEventsBatch::STATUS_OK,
                txEventLog);
            for (auto& txEvent : batch.Events) {
                *Batch->Record.AddItems() = std::move(txEvent);
            }
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Batch) {
            ctx.Send(Event->Sender, Batch.Release(), 0, Event->Cookie);
        } else {
            Self->WaitForTxEvents(SchemeShardId, std::move(Event));
        }
        Self->StartStaleTxEventsCleanup(SchemeShardId, ctx);
    }

private:
    const ui64 SchemeShardId;
    TEvReadTxEvents::TPtr Event;
    THolder<NSchemeShard::TEvSchemeShard::TEvTxEventsBatch> Batch;
};

class TDdlGateway::TTxDeleteStaleTxEvents final : public NTabletFlatExecutor::TTransactionBase<TDdlGateway> {
public:
    TTxDeleteStaleTxEvents(TDdlGateway* self, ui64 schemeShardId)
        : TTransactionBase(self)
        , SchemeShardId(schemeShardId)
    {
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        auto& journal = Self->SchemeShardIdToJournal.at(SchemeShardId);
        journal.TxEventLog.DeleteStaleEvents(Self->JournalControls.GetSettings().MaxBatchSize);
        Self->JournalRepository.SaveLogChanges(db, SchemeShardId, journal.TxEventLog);
        if (journal.State == EJournalState::Deleted && !journal.TxEventLog.HasStaleEvents()) {
            Self->JournalRepository.DeleteJournal(db, SchemeShardId);
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Self->SchemeShardIdToJournal.at(SchemeShardId).CleanupInFlight = false;
        Self->StartStaleTxEventsCleanup(SchemeShardId, ctx);
    }

private:
    const ui64 SchemeShardId;
};

void TDdlGateway::Handle(TEvReadTxEvents::TPtr& ev, const TActorContext& ctx) {
    const auto& database = ev->Get()->Record.GetDatabase();
    const auto journal = FindIf(SchemeShardIdToJournal, [&](const auto& item) {
        return item.second.State == EJournalState::Open && item.second.Database.GetPath() == database;
    });
    if (journal == SchemeShardIdToJournal.end()) {
        ctx.Send(
            ev->Sender,
            MakeTxEventsBatch(TEvTxEventsBatch::STATUS_OVERLOADED, NSchemeShard::TTxEventLog()).Release(),
            0,
            ev->Cookie);
        return;
    }
    Execute(new TTxReadTxEvents(this, journal->first, std::move(ev)), ctx);
}

void TDdlGateway::WaitForTxEvents(ui64 schemeShardId, TEvReadTxEvents::TPtr ev) {
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    if (journal.WaitingRead) {
        Send(
            journal.WaitingRead->Sender,
            MakeTxEventsBatch(TEvTxEventsBatch::STATUS_OVERLOADED, journal.TxEventLog).Release(),
            0,
            journal.WaitingRead->Cookie);
    }
    journal.WaitingRead = std::move(ev);
}

void TDdlGateway::ResumeWaitingRead(ui64 schemeShardId, const TActorContext& ctx) {
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    if (journal.WaitingRead) {
        Execute(new TTxReadTxEvents(this, schemeShardId, std::move(journal.WaitingRead)), ctx);
    }
}

void TDdlGateway::StartStaleTxEventsCleanup(ui64 schemeShardId, const TActorContext& ctx) {
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    if (journal.CleanupInFlight || !journal.TxEventLog.HasStaleEvents()) {
        return;
    }
    journal.CleanupInFlight = true;
    Execute(new TTxDeleteStaleTxEvents(this, schemeShardId), ctx);
}

}
