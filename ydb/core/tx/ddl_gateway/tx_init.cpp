#include "tablet_impl.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/protos/config.pb.h>

namespace NKikimr::NDdlGateway {

using namespace NActors;

class TDdlGateway::TTxInitSchema final : public NTabletFlatExecutor::TTransactionBase<TDdlGateway> {
public:
    explicit TTxInitSchema(TDdlGateway* self)
        : TTransactionBase(self)
    {
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb(txc.DB).Materialize<TDdlGatewaySchema>();
        return true;
    }

    void Complete(const TActorContext& ctx) override;
};

class TDdlGateway::TTxInit final : public NTabletFlatExecutor::TTransactionBase<TDdlGateway> {
public:
    explicit TTxInit(TDdlGateway* self)
        : TTransactionBase(self)
    {
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        auto intents = Self->IntentRepository.LoadDdlIntents(db);
        auto journals = Self->JournalRepository.LoadJournals(db);
        if (!intents.Ready || !journals.Ready) {
            return false;
        }
        InterruptedIntents = std::move(intents.TxIdToIntent);
        for (auto& [schemeShardId, stored] : journals.SchemeShardIdToJournal) {
            auto& journal = Self->SchemeShardIdToJournal[schemeShardId];
            journal.Database.SetPath(stored.Database);
            journal.TxEventLog = std::move(stored.TxEventLog);
            if (!Self->DatabaseToSearch.contains(stored.Database)) {
                journal.TxEventLog.SkipTxEvent();
                Self->JournalRepository.SaveLogChanges(db, schemeShardId, journal.TxEventLog);
            }
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Self->StartWork(std::move(InterruptedIntents), ctx);
    }

private:
    THashMap<ui64, NKikimrDdlGateway::TDdlIntent> InterruptedIntents;
};

void TDdlGateway::TTxInitSchema::Complete(const TActorContext& ctx) {
    Self->Execute(new TTxInit(Self), ctx);
}

void TDdlGateway::OnActivateExecutor(const TActorContext& ctx) {
    JournalControls.Register(*AppData(ctx)->Icb);
    if (AppData(ctx)->FeatureFlags.GetEnableDdlGateway()) {
        for (const auto& database : AppData(ctx)->DdlGatewayConfig.GetJournalDatabases()) {
            DatabaseToSearch.emplace(CanonizePath(database), TDatabaseSearch());
        }
    }
    Execute(new TTxInitSchema(this), ctx);
}

}
