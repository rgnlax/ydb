#include "tablet_impl.h"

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
        auto header = Self->TxEventLogRepository.LoadEventLogHeader(db);
        if (!intents.Ready || !header.Ready) {
            return false;
        }
        InterruptedIntents = std::move(intents.TxIdToIntent);
        Self->TxEventLog = std::move(header.Log);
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
    Execute(new TTxInitSchema(this), ctx);
}

}
