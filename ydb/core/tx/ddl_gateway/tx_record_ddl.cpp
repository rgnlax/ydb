#include "tablet_impl.h"

#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_PROXY

namespace NKikimr::NDdlGateway {

using namespace NActors;

namespace {

void AddRecordedChanges(const NKikimrScheme::TTxEvent& txEvent, TVector<NKikimrScheme::TTxEventObject>& changes) {
    for (const auto& object : txEvent.GetObjects()) {
        auto& change = changes.emplace_back(object);
        change.ClearDescription();
    }
}

}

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
    TTxFinishDdl(TDdlGateway* self, ui64 schemeShardId, TEvDdlJournal::TEvDdlFinished::TPtr ev)
        : TTransactionBase(self)
        , SchemeShardId(schemeShardId)
        , Event(std::move(ev))
    {
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        Self->IntentRepository.DeleteDdlIntent(db, Event->Get()->TxId);

        auto& journal = Self->SchemeShardIdToJournal[SchemeShardId];
        auto& txEventLog = journal.TxEventLog;
        const auto settings = Self->JournalControls.GetSettings();
        for (const auto& txEvent : Event->Get()->TxEvents) {
            if (journal.ResyncStart) {
                AddRecordedChanges(txEvent, journal.ResyncStart->RecordedChanges);
            }
            if (static_cast<ui64>(txEvent.ByteSizeLong()) > settings.MaxEventBytes) {
                YDB_LOG_WARN("DdlGateway does not store a too large tx event",
                    {"tabletId", Self->TabletID()},
                    {"txId", Event->Get()->TxId},
                    {"eventBytes", txEvent.ByteSizeLong()});
                txEventLog.Activate();
                txEventLog.SkipTxEvent();
            } else {
                txEventLog.RegisterTxEvent(txEvent, settings);
            }
        }
        if (Event->Get()->NeedsResync) {
            txEventLog.Activate();
            txEventLog.SkipTxEvent();
            Self->CancelResyncStart(SchemeShardId);
        }
        Self->JournalRepository.SaveLogChanges(db, SchemeShardId, txEventLog);
        if (auto* recorder = Self->TxIdToRecorder.FindPtr(Event->Get()->TxId)) {
            recorder->IsRecorded = true;
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Self->TxIdToRecorder.erase(Event->Get()->TxId);
        Self->ReleaseDdlQueue(Event->Get()->TxId);
        Self->ResumeWaitingRead(SchemeShardId, ctx);
        Self->StartStaleTxEventsCleanup(SchemeShardId, ctx);
    }

private:
    const ui64 SchemeShardId;
    const TEvDdlJournal::TEvDdlFinished::TPtr Event;
};

void TDdlGateway::Handle(TEvDdlJournal::TEvSaveIntent::TPtr& ev, const TActorContext& ctx) {
    if (auto* recorder = TxIdToRecorder.FindPtr(ev->Get()->TxId)) {
        recorder->SavedIntent = ev->Get()->Intent;
        Execute(new TTxSaveIntent(this, std::move(ev)), ctx);
    }
}

void TDdlGateway::Handle(TEvDdlJournal::TEvDdlFinished::TPtr& ev, const TActorContext& ctx) {
    if (const auto* recorder = TxIdToRecorder.FindPtr(ev->Get()->TxId)) {
        Execute(new TTxFinishDdl(this, recorder->SchemeShardId, std::move(ev)), ctx);
    }
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
