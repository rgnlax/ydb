#pragma once

#include <ydb/core/tx/ddl_gateway/public/events.h>

namespace NActors {
    class IActor;
}

namespace NKikimr::NDdlGateway {

NActors::IActor* CreateDdlForwarder(
    const NActors::TActorId& gateway,
    TEvDdlGateway::TEvForwardDdl::TPtr request);

}
