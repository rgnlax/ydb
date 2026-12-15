#include "console_tenants_manager.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS_TENANTS

namespace NKikimr::NConsole {

using namespace NOperationId;

class TTenantsManager::TTxRemoveTenantDone : public TTransactionBase<TTenantsManager> {
public:
    TTxRemoveTenantDone(TTenant::TPtr tenant, TTenantsManager *self)
        : TBase(self)
        , Tenant(tenant)
    {
    }

    bool Execute(TTransactionContext &txc, const TActorContext &executorCtx) override
    {
        auto ctx = executorCtx.MakeFor(Self->SelfId());
        // A retry can queue a second completion while the last pool state
        // is being committed. Never remove a tenant recreated at this path.
        if (Tenant != Self->GetTenant(Tenant->Path) || Tenant->State != TTenant::REMOVING_POOLS) {
            Tenant = nullptr;
            return true;
        }

        YDB_LOG_DEBUG_CTX(ctx, "TTxRemoveTenantDone execute",
            {"tenantPath", Tenant->Path},
            {"txId", Tenant->TxId});

        Self->DbRemoveComputationalUnits(Tenant, txc, ctx);
        Self->DbRemoveTenantAndPools(Tenant, txc, ctx);
        Self->DbUpdateRemovedTenant(Tenant, Ydb::StatusIds::SUCCESS, txc, ctx);
        if (Tenant->ConfirmedSubdomain) {
            Events = Self->PublishDatabaseEvent(txc, Tenant, TTenant::REMOVE);
        }

        return true;
    }

    void Complete(const TActorContext &executorCtx) override
    {
        auto ctx = executorCtx.MakeFor(Self->SelfId());
        YDB_LOG_DEBUG_CTX(ctx, "TTxRemoveTenantDone complete");

        if (Tenant) {
            Self->EnqueueDatabaseEvents(std::move(Events), ctx);
            Self->SendTenantNotifications(Tenant, TTenant::REMOVE, Ydb::StatusIds::SUCCESS, ctx);
            Self->Counters.Inc(Ydb::StatusIds::SUCCESS, COUNTER_REMOVE_RESPONSES);
            Self->RemoveTenant(Tenant);
        }

        Self->TxProcessor->TxCompleted(this, ctx);
    }

private:
    TVector<NSchemeObjectEvents::TOutboxRecord> Events;
    TTenant::TPtr Tenant;
};

ITransaction *TTenantsManager::CreateTxRemoveTenantDone(TTenant::TPtr tenant)
{
    return new TTxRemoveTenantDone(tenant, this);
}

} // namespace NKikimr::NConsole
