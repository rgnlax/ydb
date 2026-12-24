#include "tablet_impl.h"

namespace NKikimr::NDdlGateway {

using namespace NActors;

class TDdlGateway::TTxSaveIntent final : public NTabletFlatExecutor::TTransactionBase<TDdlGateway> {
public:
    TTxSaveIntent(TDdlGateway* self, TEvDdlJournal::TEvSaveIntent::TPtr ev)
        : TTransactionBase(self)
        , Event(std::move(ev))
    {
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        Self->IntentRepository.InsertDdlIntent(db, Event->Get()->TxId, Event->Get()->Intent);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(Event->Sender, new TEvDdlJournal::TEvIntentSaved(), 0, Event->Cookie);
    }

private:
    const TEvDdlJournal::TEvSaveIntent::TPtr Event;
};

class TDdlGateway::TTxFinishDdl final : public NTabletFlatExecutor::TTransactionBase<TDdlGateway> {
public:
    TTxFinishDdl(TDdlGateway* self, TEvDdlJournal::TEvDdlFinished::TPtr ev)
        : TTransactionBase(self)
        , Event(std::move(ev))
    {
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        Self->IntentRepository.DeleteDdlIntent(db, Event->Get()->TxId);
        for (const auto& txEvent : Event->Get()->TxEvents) {
            if (static_cast<ui64>(txEvent.ByteSizeLong()) > Self->TxEventLogSettings.MaxEventBytes) {
                Self->TxEventLog.Activate();
                Self->TxEventLog.SkipTxEvent();
            } else {
                Self->TxEventLog.RegisterTxEvent(txEvent, Self->TxEventLogSettings);
            }
        }
        Self->TxEventLogRepository.SaveLogChanges(db, Self->TxEventLog);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Self->ReleaseDdl(Event->Get()->TxId);
        Self->ResumeWaitingRead(ctx);
        Self->StartStaleTxEventsCleanup(ctx);
    }

private:
    const TEvDdlJournal::TEvDdlFinished::TPtr Event;
};

void TDdlGateway::Handle(TEvDdlJournal::TEvSaveIntent::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSaveIntent(this, std::move(ev)), ctx);
}

void TDdlGateway::Handle(TEvDdlJournal::TEvDdlFinished::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxFinishDdl(this, std::move(ev)), ctx);
}

}
