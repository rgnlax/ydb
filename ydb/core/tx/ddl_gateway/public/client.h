#pragma once

#include "events.h"

#include <ydb/library/actors/core/actorid.h>

#include <util/generic/ptr.h>

#include <type_traits>

namespace NActors {
    class IActor;
}

namespace NKikimr::NDdlGateway {

enum class ESchemeShardConnection {
    Pipe,
    PipeCache,
};

template <typename TRecord>
inline constexpr bool IsDdlRecord =
    std::is_constructible_v<TEvDdlGateway::TEvForwardDdl, ui64, TRecord&&>;

bool IsDdlGatewayEnabled();

NActors::IActor* CreateDdlGatewayClient(
    const NActors::TActorId& owner,
    ESchemeShardConnection replacedConnection,
    THolder<TEvDdlGateway::TEvForwardDdl> request);

}
