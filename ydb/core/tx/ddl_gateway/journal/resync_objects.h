#pragma once

#include "resync_list.h"

#include <ydb/library/actors/core/actorid.h>

#include <util/generic/string.h>

#include <memory>

namespace NActors {
    class IActor;
}

namespace NKikimr::NDdlGateway {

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
    std::shared_ptr<const TResyncList> list,
    const TResyncBatchRequest& request);

}
