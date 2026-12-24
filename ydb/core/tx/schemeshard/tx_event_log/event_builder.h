#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/schemeshard/schemeshard_identificators.h>

#include <util/datetime/base.h>
#include <util/generic/vector.h>

#include <optional>

namespace NActors {
    struct TActorContext;
}

namespace NKikimr::NSchemeShard {

class TSchemeShard;
struct TOperation;

NKikimrScheme::TTxEventRequest BuildTxEventRequest(
    ui32 requestIndex,
    const NKikimrSchemeOp::TModifyScheme& modifyScheme,
    TTxId txId,
    const TVector<TSubTxId>& partIds,
    TSchemeShard& schemeShard);

std::optional<NKikimrScheme::TTxEvent> BuildTxEvent(
    NKikimrScheme::TTxEventRequest request,
    const TOperation& operation,
    TSchemeShard& schemeShard,
    ui64 maxEventBytes,
    const NActors::TActorContext& ctx);

TVector<TPathId> ListResyncPaths(const TSchemeShard& schemeShard);

std::optional<NKikimrScheme::TTxEvent> BuildResyncTxEvent(
    TPathId pathId,
    TSchemeShard& schemeShard,
    const NActors::TActorContext& ctx);

}
