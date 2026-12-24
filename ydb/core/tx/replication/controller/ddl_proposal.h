#pragma once

#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/library/actors/core/actorid.h>

#include <util/generic/ptr.h>

namespace NKikimr::NReplication::NController {

void ProposeDdl(
    const TActorId& sender,
    const TActorId& pipeCache,
    ui64 schemeShardId,
    THolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction> request);

}
