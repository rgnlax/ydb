#include "tablet_impl.h"

namespace NKikimr::NDdlGateway {

using namespace NActors;

class TDdlGateway::TTxOpenJournal final : public NTabletFlatExecutor::TTransactionBase<TDdlGateway> {
public:
    TTxOpenJournal(TDdlGateway* self, ui64 schemeShardId)
        : TTransactionBase(self)
        , SchemeShardId(schemeShardId)
    {
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        const auto& journal = Self->SchemeShardIdToJournal.at(SchemeShardId);
        Self->JournalRepository.SaveDatabase(db, SchemeShardId, journal.Database.GetPath());
        return true;
    }

    void Complete(const TActorContext&) override {
        Self->FinishOpenJournal(SchemeShardId);
    }

private:
    const ui64 SchemeShardId;
};

class TDdlGateway::TTxCloseJournal final : public NTabletFlatExecutor::TTransactionBase<TDdlGateway> {
public:
    TTxCloseJournal(TDdlGateway* self, ui64 schemeShardId, TVector<ui64> interruptedTxIds)
        : TTransactionBase(self)
        , SchemeShardId(schemeShardId)
        , InterruptedTxIds(std::move(interruptedTxIds))
    {
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        for (const ui64 txId : InterruptedTxIds) {
            Self->IntentRepository.DeleteDdlIntent(db, txId);
        }
        auto& journal = Self->SchemeShardIdToJournal.at(SchemeShardId);
        journal.State = EJournalState::Cleaning;
        journal.TxEventLog.ConfirmSentUpTo(Max<ui64>(), 0, Self->JournalControls.GetSettings());
        Self->JournalRepository.SaveLogChanges(db, SchemeShardId, journal.TxEventLog);
        Self->DeleteCleanJournal(db, SchemeShardId);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Self->StartStaleTxEventsCleanup(SchemeShardId, ctx);
    }

private:
    const ui64 SchemeShardId;
    const TVector<ui64> InterruptedTxIds;
};

void TDdlGateway::DeleteCleanJournal(NIceDb::TNiceDb& db, ui64 schemeShardId) {
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    if (journal.State != EJournalState::Cleaning || journal.TxEventLog.HasStaleEvents()) {
        return;
    }
    JournalRepository.DeleteJournal(db, schemeShardId);
    const bool cleanupInFlight = journal.CleanupInFlight;
    journal = TJournal();
    journal.CleanupInFlight = cleanupInFlight;
}

void TDdlGateway::ExecuteOpenJournal(ui64 schemeShardId, const TActorContext& ctx) {
    Execute(new TTxOpenJournal(this, schemeShardId), ctx);
}

void TDdlGateway::ExecuteCloseJournal(
    ui64 schemeShardId,
    TVector<ui64> interruptedTxIds,
    const TActorContext& ctx)
{
    Execute(new TTxCloseJournal(this, schemeShardId, std::move(interruptedTxIds)), ctx);
}

}
