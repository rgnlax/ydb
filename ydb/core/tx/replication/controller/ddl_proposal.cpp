#include "ddl_proposal.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/tx/ddl_gateway/public/client.h>
#include <ydb/library/actors/core/actor.h>

namespace NKikimr::NReplication::NController {

void ProposeDdl(
    const TActorId& sender,
    const TActorId& pipeCache,
    ui64 schemeShardId,
    THolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction> request)
{
    if (NDdlGateway::IsDdlGatewayEnabled()) {
        TActivationContext::Register(NDdlGateway::CreateDdlGatewayClient(
            sender,
            NDdlGateway::ESchemeShardConnection::PipeCache,
            MakeHolder<NDdlGateway::TEvDdlGateway::TEvForwardDdl>(schemeShardId, std::move(request->Record))));
        return;
    }

    TActivationContext::Send(new IEventHandle(
        pipeCache,
        sender,
        new TEvPipeCache::TEvForward(request.Release(), schemeShardId, true)));
}

}
