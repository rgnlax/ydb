#include "ddl_forwarder.h"

#include <ydb/core/base/tablet_pipe.h>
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

template <typename TEvRequest, typename TRecord>
THolder<IEventBase> MakeRequest(TRecord& record) {
    auto request = MakeHolder<TEvRequest>();
    request->Record.Swap(&record);
    return request;
}

THolder<IEventBase> MakeSchemeShardRequest(NKikimrDdlGateway::TEvForwardDdl& record) {
    switch (record.GetDdlCase()) {
        case NKikimrDdlGateway::TEvForwardDdl::kModifyScheme:
            return MakeRequest<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(
                *record.MutableModifyScheme());
        case NKikimrDdlGateway::TEvForwardDdl::kCreateIndexBuild:
            return MakeRequest<NSchemeShard::TEvIndexBuilder::TEvCreateRequest>(*record.MutableCreateIndexBuild());
        case NKikimrDdlGateway::TEvForwardDdl::kSetColumnConstraint:
            return MakeRequest<NSchemeShard::TEvSetColumnConstraint::TEvCreateRequest>(
                *record.MutableSetColumnConstraint());
        case NKikimrDdlGateway::TEvForwardDdl::kCreateImport:
            return MakeRequest<NSchemeShard::TEvImport::TEvCreateImportRequest>(*record.MutableCreateImport());
        case NKikimrDdlGateway::TEvForwardDdl::DDL_NOT_SET:
            return nullptr;
    }
}

class TDdlForwarder final : public TActorBootstrapped<TDdlForwarder> {
public:
    static constexpr char ActorName[] = "DDL_GATEWAY_FORWARDER";

    TDdlForwarder(const TActorId& gateway, TEvDdlGateway::TEvForwardDdl::TPtr request)
        : Gateway(gateway)
        , Request(std::move(request))
        , SchemeShardId(Request->Get()->Record.GetSchemeShardId())
    {
    }

    void Bootstrap() {
        if (!SchemeShardId) {
            return ReportUnavailable();
        }

        Become(&TThis::StateWork);

        NTabletPipe::TClientConfig config;
        config.RetryPolicy = {.RetryLimitCount = 3};
        SchemeShardPipe = RegisterWithSameMailbox(NTabletPipe::CreateClient(SelfId(), SchemeShardId, config));
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            fFunc(NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult::EventType, ForwardResult);
            fFunc(NSchemeShard::TEvIndexBuilder::TEvCreateResponse::EventType, ForwardResult);
            fFunc(NSchemeShard::TEvSetColumnConstraint::TEvCreateResponse::EventType, ForwardResult);
            fFunc(NSchemeShard::TEvImport::TEvCreateImportResponse::EventType, ForwardResult);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            sFunc(TEvTabletPipe::TEvClientDestroyed, ReportUnavailable);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
        auto& record = Request->Get()->Record;
        const bool isExpectedGeneration = !record.HasSchemeShardGeneration()
            || record.GetSchemeShardGeneration() == ev->Get()->Generation;
        if (ev->Get()->Status != NKikimrProto::OK || !isExpectedGeneration) {
            return ReportUnavailable();
        }

        auto schemeShardRequest = MakeSchemeShardRequest(record);
        if (!schemeShardRequest) {
            return ReportUnavailable();
        }
        NTabletPipe::SendData(SelfId(), SchemeShardPipe, schemeShardRequest.Release());
    }

    void ForwardResult(TAutoPtr<IEventHandle>& ev) {
        Forward(ev, Request->Sender);
        PassAway();
    }

    void ReportUnavailable() {
        YDB_LOG_WARN("DdlGateway has no result of a DDL from SchemeShard",
            {"selfId", SelfId()},
            {"schemeShardId", SchemeShardId});

        Send(Request->Sender, new TEvDdlGateway::TEvSchemeShardUnavailable(SchemeShardId), 0, Request->Cookie);
        PassAway();
    }

    void PassAway() override {
        NTabletPipe::CloseAndForgetClient(SelfId(), SchemeShardPipe);
        Send(Gateway, new TEvents::TEvGone());
        TActorBootstrapped::PassAway();
    }

    const TActorId Gateway;
    const TEvDdlGateway::TEvForwardDdl::TPtr Request;
    const ui64 SchemeShardId;
    TActorId SchemeShardPipe;
};

}

IActor* CreateDdlForwarder(const TActorId& gateway, TEvDdlGateway::TEvForwardDdl::TPtr request) {
    return new TDdlForwarder(gateway, std::move(request));
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
