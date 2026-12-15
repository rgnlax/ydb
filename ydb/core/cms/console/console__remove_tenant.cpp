#include "console_tenants_manager.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS_TENANTS

namespace NKikimr::NConsole {

using namespace NOperationId;

class TTenantsManager::TTxRemoveTenant : public TTransactionBase<TTenantsManager> {
public:
    TTxRemoveTenant(TEvConsole::TEvRemoveTenantRequest::TPtr ev, TTenantsManager *self)
        : TBase(self)
        , Sender(ev->Sender)
        , Cookie(ev->Cookie)
        , Request(std::move(ev->Get()->Record))
    {
    }

    TTxRemoveTenant(TEvConsole::TEvReplicateDatabaseRequest::TPtr ev, TTenantsManager *self)
        : TBase(self)
        , Sender(ev->Sender)
        , Cookie(ev->Cookie)
        , Replicated(true)
    {
        auto& record = ev->Get()->Record;
        Request.MutableRequest()->Swap(record.MutableRemove());
        Request.SetUserToken(record.GetUserToken());
        Request.SetExpectedReplicationOwner(record.GetReplicationOwner());
    }

    bool Error(Ydb::StatusIds::StatusCode code, const TString &error,
               const TActorContext &ctx)
    {
        YDB_LOG_DEBUG_CTX(ctx, "Cannot remove tenant",
            {"error", error});

        auto &operation = *Response->Record.MutableResponse()->mutable_operation();
        operation.set_ready(true);
        operation.set_status(code);
        auto issue = operation.add_issues();
        issue->set_severity(NYql::TSeverityIds::S_ERROR);
        issue->set_message(error);

        Tenant = nullptr;

        return true;
    }

    void FillTenantResponse()
    {
        Y_ABORT_UNLESS(Tenant);
        Ydb::TOperationId id = Self->MakeOperationId(Tenant, TTenant::REMOVE);
        auto &operation = *Response->Record.MutableResponse()->mutable_operation();
        operation.set_ready(false);
        operation.set_id(ProtoToString(id));
    }

    bool Execute(TTransactionContext &txc, const TActorContext &executorCtx) override
    {
        auto ctx = executorCtx.MakeFor(Self->SelfId());
        Ydb::StatusIds::StatusCode code;
        TString error;

        auto &rec = Request.GetRequest();
        auto &token = Request.GetUserToken();
        auto &peer = Request.GetPeerName();

        YDB_LOG_DEBUG_CTX(ctx, "TTxRemoveTenant execute",
            {"path", rec.path()});

        Response = new TEvConsole::TEvRemoveTenantResponse;

        if (!Self->CheckAccess(token, code, error, ctx))
            return Error(code, error, ctx);
        if (!Replicated && Request.HasExpectedReplicationOwner()) {
            return Error(Ydb::StatusIds::PRECONDITION_FAILED, "Use a database replication request", ctx);
        }

        auto path = CanonizePath(rec.path());
        Tenant = Self->GetTenant(path);
        if (!Tenant)
            return Error(Ydb::StatusIds::NOT_FOUND,
                         Sprintf("Database '%s' doesn't exist", path.data()), ctx);

        const auto& owner = Request.GetExpectedReplicationOwner();
        if (owner && owner != Tenant->ReplicationOwner) {
            return Error(Ydb::StatusIds::PRECONDITION_FAILED, "Database is not owned by this replication generation", ctx);
        }
        if (Tenant->IsRemoving()) {
            FillTenantResponse();
            // Set null to avoid removal actions trigger.
            Tenant = nullptr;
            return true;
        } else if ((!Tenant->IsConfiguring() && !Tenant->IsRunning())
            || (Tenant->ReplicationOwner && !Tenant->ConfirmedSubdomain && !Tenant->IsReplicationCreateFailed())) {
            return Error(Ydb::StatusIds::UNAVAILABLE,
                         Sprintf("Database '%s' is busy", path.data()), ctx);
        } else if (Tenant->HostedTenants) {
            return Error(Ydb::StatusIds::PRECONDITION_FAILED,
                         Sprintf("Database '%s' has serverless databases. Remove all of them first", path.data()), ctx);
        }

        Tenant->TxId = ctx.Now().GetValue();
        FillTenantResponse();

        Self->DbUpdateTenantState(Tenant, TTenant::REMOVING_SUBDOMAIN, txc, ctx);
        Self->DbUpdateTenantUserToken(Tenant, token, txc, ctx);
        Self->DbUpdateTenantPeerName(Tenant, peer, txc, ctx);

        return true;
    }

    void Complete(const TActorContext &executorCtx) override
    {
        auto ctx = executorCtx.MakeFor(Self->SelfId());
        YDB_LOG_DEBUG_CTX(ctx, "TTxRemoveTenant complete");

        Y_ABORT_UNLESS(Response);
        if (Response->Record.GetResponse().operation().status())
            Self->Counters.Inc(Response->Record.GetResponse().operation().status(),
                               COUNTER_REMOVE_RESPONSES);

        YDB_LOG_TRACE_CTX(ctx, "Send",
            {"ev", Response->ToString()});
        if (Replicated) {
            auto result = MakeHolder<TEvConsole::TEvReplicateDatabaseResponse>();
            result->Record.MutableResponse()->mutable_operation()->Swap(Response->Record.MutableResponse()->mutable_operation());
            ctx.Send(Sender, result.Release(), 0, Cookie);
        } else {
            ctx.Send(Sender, Response.Release(), 0, Cookie);
        }

        if (Tenant) {
            if (Tenant->IsCreating())
                Self->SendTenantNotifications(Tenant, TTenant::CREATE,
                                              Ydb::StatusIds::ABORTED, ctx);

            Self->ChangeTenantState(Tenant, TTenant::REMOVING_SUBDOMAIN, ctx);
            Tenant->UserToken = NACLib::TUserToken(Request.GetUserToken());
            Tenant->Worker = TActorId();

            Self->ProcessTenantActions(Tenant, ctx);
        }

        Self->TxProcessor->TxCompleted(this, ctx);
    }

private:
    const TActorId Sender;
    const ui64 Cookie;
    const bool Replicated = false;
    NKikimrConsole::TRemoveTenantRequest Request;
    TAutoPtr<TEvConsole::TEvRemoveTenantResponse> Response;
    TTenant::TPtr Tenant;
};

ITransaction *TTenantsManager::CreateTxRemoveTenant(TEvConsole::TEvRemoveTenantRequest::TPtr &ev)
{
    return new TTxRemoveTenant(ev, this);
}

ITransaction *TTenantsManager::CreateTxRemoveTenant(TEvConsole::TEvReplicateDatabaseRequest::TPtr &ev)
{
    return new TTxRemoveTenant(ev, this);
}

} // namespace NKikimr::NConsole
