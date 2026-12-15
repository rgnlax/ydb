#include "console_tenants_manager.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS_TENANTS

namespace NKikimr::NConsole {

class TTenantsManager::TTxUpdateConfirmedSubdomain : public TTransactionBase<TTenantsManager> {
public:
    TTxUpdateConfirmedSubdomain(TTenantsManager *self,
                                const TString &path,
                                ui64 version,
                                TActorId worker)
        : TBase(self)
        , Path(path)
        , Version(version)
        , Worker(worker)
    {
    }

    bool Execute(TTransactionContext &txc, const TActorContext &executorCtx) override
    {
        auto ctx = executorCtx.MakeFor(Self->SelfId());
        YDB_LOG_DEBUG_CTX(ctx, "TTxUpdateConfirmedSubdomain execute",
            {"tenantPath", Path},
            {"version", Version});

        Tenant = Self->GetTenant(Path);
        if (!Tenant) {
            YDB_LOG_ERROR_CTX(ctx, "TTxUpdateConfirmedSubdomain cannot find tenant",
                {"tenantPath", Path});
            return true;
        }

        if (Tenant->Worker != Worker || Tenant->IsRemoving()) {
            Tenant = nullptr;
            return true;
        }

        // An alter may have advanced the desired version while this worker
        // was in flight. Let ProcessTenantActions configure it before CREATE.
        if (Tenant->State == TTenant::CONFIGURING_SUBDOMAIN && Version != Tenant->SubdomainVersion) {
            return true;
        }

        if (Tenant->State == TTenant::CONFIGURING_SUBDOMAIN) {
            Self->DbUpdateTenantState(Tenant, TTenant::RUNNING, txc, ctx);
            Events = Self->PublishDatabaseEvent(txc, Tenant, TTenant::CREATE);
        }
        Self->DbUpdateConfirmedSubdomain(Tenant, Version, txc, ctx);
        Confirmed = true;

        return true;
    }

    void Complete(const TActorContext &executorCtx) override
    {
        auto ctx = executorCtx.MakeFor(Self->SelfId());
        YDB_LOG_DEBUG_CTX(ctx, "TTxUpdateConfirmedSubdomain complete",
            {"tenantPath", Path});

        if (Tenant) {
            if (Tenant->Worker == Worker)
                Tenant->Worker = TActorId();
            if (Confirmed) {
                Tenant->ConfirmedSubdomain = Version;
            }
            if (Confirmed && Tenant->State == TTenant::CONFIGURING_SUBDOMAIN) {
                Tenant->State = TTenant::RUNNING;
                Self->EnqueueDatabaseEvents(std::move(Events), ctx);
                Self->SendTenantNotifications(Tenant, TTenant::CREATE,
                                              Ydb::StatusIds::SUCCESS, ctx);
            }
            Self->ProcessTenantActions(Tenant, ctx);
        }

        Self->TxProcessor->TxCompleted(this, ctx);
    }

private:
    TVector<NSchemeObjectEvents::TOutboxRecord> Events;
    TTenant::TPtr Tenant;
    TString Path;
    ui64 Version;
    TActorId Worker;
    bool Confirmed = false;
};

ITransaction *TTenantsManager::CreateTxUpdateConfirmedSubdomain(const TString &path,
                                                                ui64 version,
                                                                TActorId worker)
{
    return new TTxUpdateConfirmedSubdomain(this, path, version, worker);
}

} // namespace NKikimr::NConsole
