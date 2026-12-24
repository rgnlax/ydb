#include "tablet_impl.h"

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
    TTxReadTxEvents(TDdlGateway* self, TEvReadTxEvents::TPtr ev)
        : TTransactionBase(self)
        , Event(std::move(ev))
    {
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        auto& txEventLog = Self->TxEventLog;
        const auto& settings = Self->TxEventLogSettings;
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
        const auto confirmed = Self->TxEventLogRepository.LoadConfirmedBytes(db, confirmedSeqNo);
        NSchemeShard::TReadEventBatchResult batch{.Ready = true, .Events = {}};
        if (!needsResync && !shouldWait) {
            batch = Self->TxEventLogRepository.ReadEventBatch(db, fromSeqNo, GetBatchSize(), settings.MaxBatchBytes);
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
        Self->TxEventLogRepository.SaveLogChanges(db, txEventLog);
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
            Self->WaitForTxEvents(std::move(Event));
        }
        Self->StartStaleTxEventsCleanup(ctx);
    }

private:
    ui64 GetBatchSize() const {
        const ui64 requested = Event->Get()->Record.GetMaxBatchSize();
        const ui64 limit = Self->TxEventLogSettings.MaxBatchSize;
        return requested > 0 ? std::min(requested, limit) : limit;
    }

    TEvReadTxEvents::TPtr Event;
    THolder<NSchemeShard::TEvSchemeShard::TEvTxEventsBatch> Batch;
};

class TDdlGateway::TTxDeleteStaleTxEvents final : public NTabletFlatExecutor::TTransactionBase<TDdlGateway> {
public:
    explicit TTxDeleteStaleTxEvents(TDdlGateway* self)
        : TTransactionBase(self)
    {
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        Self->TxEventLog.DeleteStaleEvents(Self->TxEventLogSettings.MaxBatchSize);
        Self->TxEventLogRepository.SaveLogChanges(db, Self->TxEventLog);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Self->CleanupInFlight = false;
        Self->StartStaleTxEventsCleanup(ctx);
    }
};

void TDdlGateway::Handle(TEvReadTxEvents::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxReadTxEvents(this, std::move(ev)), ctx);
}

void TDdlGateway::WaitForTxEvents(TEvReadTxEvents::TPtr ev) {
    if (WaitingRead) {
        Send(
            WaitingRead->Sender,
            MakeTxEventsBatch(TEvTxEventsBatch::STATUS_OVERLOADED, TxEventLog).Release(),
            0,
            WaitingRead->Cookie);
    }
    WaitingRead = std::move(ev);
}

void TDdlGateway::ResumeWaitingRead(const TActorContext& ctx) {
    if (WaitingRead) {
        Execute(new TTxReadTxEvents(this, std::move(WaitingRead)), ctx);
    }
}

void TDdlGateway::StartStaleTxEventsCleanup(const TActorContext& ctx) {
    if (CleanupInFlight || !TxEventLog.HasStaleEvents()) {
        return;
    }
    CleanupInFlight = true;
    Execute(new TTxDeleteStaleTxEvents(this), ctx);
}

}
