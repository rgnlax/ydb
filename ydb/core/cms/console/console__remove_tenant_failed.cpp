#include "console_tenants_manager.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS_TENANTS

namespace NKikimr::NConsole {

using namespace NOperationId;

class TTenantsManager::TTxRemoveTenantFailed : public TTransactionBase<TTenantsManager> {
public:
    TTxRemoveTenantFailed(TTenant::TPtr tenant,
                          Ydb::StatusIds::StatusCode code,
                          TTenantsManager *self)
        : TBase(self)
        , Tenant(tenant)
        , Code(code)
    {
    }

    bool Execute(TTransactionContext &txc, const TActorContext &executorCtx) override
    {
        auto ctx = executorCtx.MakeFor(Self->SelfId());
        // We can cancel tenant removal only if the first stage
        // (subdomain removal) fails.
        Y_ABORT_UNLESS(Tenant->State == TTenant::REMOVING_SUBDOMAIN);

        YDB_LOG_DEBUG_CTX(ctx, "TTxRemoveTenantFailed execute",
            {"tenantPath", Tenant->Path},
            {"txId", Tenant->TxId});

        if (Tenant->ReplicationOwner && !Tenant->ConfirmedSubdomain) {
            RestoreState = TTenant::CONFIGURING_SUBDOMAIN;
        }
        Self->DbUpdateTenantState(Tenant, RestoreState, txc, ctx);
        Self->DbUpdateRemovedTenant(Tenant, Code, txc, ctx);

        return true;
    }

    void Complete(const TActorContext &executorCtx) override
    {
        auto ctx = executorCtx.MakeFor(Self->SelfId());
        YDB_LOG_DEBUG_CTX(ctx, "TTxRemoveTenantFailed complete");

        Self->SendTenantNotifications(Tenant, TTenant::REMOVE, Code, ctx);
        Self->Counters.Inc(Ydb::StatusIds::SUCCESS, COUNTER_REMOVE_RESPONSES);

        Tenant->State = RestoreState;
        Tenant->Worker = TActorId();

        Self->RemoveTenantFailed(Tenant, Code);
        Self->ProcessTenantActions(Tenant, ctx);

        Self->TxProcessor->TxCompleted(this, ctx);
    }

private:
    TTenant::TPtr Tenant;
    TTenant::EState RestoreState = TTenant::RUNNING;
    Ydb::StatusIds::StatusCode Code;
};

ITransaction *TTenantsManager::CreateTxRemoveTenantFailed(TTenant::TPtr tenant,
                                                          Ydb::StatusIds::StatusCode code)
{
    return new TTxRemoveTenantFailed(tenant, code, this);
}

} // namespace NKikimr::NConsole
