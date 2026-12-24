#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/library/actors/core/actorid.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <memory>

namespace NActors {
    class IActor;
}

namespace NKikimr::NDdlGateway {

using TResyncObjects = TVector<NKikimrScheme::TTxEventPath>;
using TResyncObjectsPtr = std::shared_ptr<const TResyncObjects>;

struct TResyncBatchRequest {
    NActors::TActorId Sender;
    ui64 Cookie = 0;
    ui64 FromIndex = 0;
    ui64 MaxBatchBytes = 0;
};

NActors::IActor* CreateResyncLister(const NActors::TActorId& gateway, ui64 schemeShardId, const TString& database);

NActors::IActor* CreateResyncReader(
    ui64 schemeShardId,
    const NKikimrScheme::TTxEventPath& database,
    TResyncObjectsPtr objects,
    const TResyncBatchRequest& request);

}
