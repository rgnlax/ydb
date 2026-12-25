#include "client.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_import.h>
#include <ydb/core/tx/schemeshard/schemeshard_set_column_constraint.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_PROXY

namespace NKikimr::NDdlGateway {

namespace {

using namespace NActors;

class TDdlGatewayClient final : public TActorBootstrapped<TDdlGatewayClient> {
public:
    static constexpr char ActorName[] = "DDL_GATEWAY_CLIENT";

    TDdlGatewayClient(
        const TActorId& owner,
        ESchemeShardConnection replacedConnection,
        THolder<TEvDdlGateway::TEvForwardDdl> request)
        : Owner(owner)
        , ReplacedConnection(replacedConnection)
        , SchemeShardId(request->Record.GetSchemeShardId())
        , Request(std::move(request))
    {
    }

    void Bootstrap() {
        Become(&TThis::StateWork);

        NTabletPipe::TClientConfig config;
        config.RetryPolicy = {.RetryLimitCount = 3};
        GatewayPipe = RegisterWithSameMailbox(NTabletPipe::CreateClient(SelfId(), MakeDdlGatewayID(), config));
        NTabletPipe::SendData(SelfId(), GatewayPipe, Request.Release());
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            fFunc(NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult::EventType, ForwardResult);
            fFunc(NSchemeShard::TEvIndexBuilder::TEvCreateResponse::EventType, ForwardResult);
            fFunc(NSchemeShard::TEvSetColumnConstraint::TEvCreateResponse::EventType, ForwardResult);
            fFunc(NSchemeShard::TEvImport::TEvCreateImportResponse::EventType, ForwardResult);
            sFunc(TEvDdlGateway::TEvSchemeShardUnavailable, ReportConnectionLost);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            sFunc(TEvTabletPipe::TEvClientDestroyed, ReportConnectionLost);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
        if (ev->Get()->Status != NKikimrProto::OK) {
            ReportConnectionLost();
        }
    }

    void ForwardResult(TAutoPtr<IEventHandle>& ev) {
        Forward(ev, Owner);
        PassAway();
    }

    void ReportConnectionLost() {
        YDB_LOG_WARN("DDL through DdlGateway has no result: connection lost",
            {"selfId", SelfId()},
            {"schemeShardId", SchemeShardId});

        switch (ReplacedConnection) {
            case ESchemeShardConnection::Pipe:
                Send(Owner, new TEvTabletPipe::TEvClientDestroyed(SchemeShardId, SelfId(), TActorId()));
                break;
            case ESchemeShardConnection::PipeCache:
                Send(Owner, new TEvPipeCache::TEvDeliveryProblem(SchemeShardId, true, false, false));
                break;
        }
        PassAway();
    }

    void PassAway() override {
        NTabletPipe::CloseAndForgetClient(SelfId(), GatewayPipe);
        TActorBootstrapped::PassAway();
    }

    const TActorId Owner;
    const ESchemeShardConnection ReplacedConnection;
    const ui64 SchemeShardId;
    THolder<TEvDdlGateway::TEvForwardDdl> Request;
    TActorId GatewayPipe;
};

}

bool IsDdlGatewayEnabled() {
    return AppData()->FeatureFlags.GetEnableDdlGateway();
}

IActor* CreateDdlGatewayClient(
    const TActorId& owner,
    ESchemeShardConnection replacedConnection,
    THolder<TEvDdlGateway::TEvForwardDdl> request)
{
    return new TDdlGatewayClient(owner, replacedConnection, std::move(request));
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
