#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard_identificators.h>

#include <util/datetime/base.h>
#include <util/generic/vector.h>

namespace NActors {
    struct TActorContext;
}

namespace NKikimr::NSchemeShard {

class TSchemeShard;

NKikimrScheme::TTxEventRequest BuildTxEventRequest(
    ui32 requestIndex,
    const NKikimrSchemeOp::TModifyScheme& modifyScheme,
    const TVector<TSubTxId>& partIds);

NKikimrScheme::TTxEvent BuildTxEvent(
    NKikimrScheme::TTxEventRequest request,
    TTxId txId,
    TSchemeShard& schemeShard,
    const NActors::TActorContext& ctx);

}
