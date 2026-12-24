#pragma once

#include <ydb/core/base/blobstorage.h>
#include <ydb/library/actors/core/actor.h>

namespace NKikimr::NDdlGateway {

NActors::IActor* CreateDdlGateway(const NActors::TActorId& tablet, TTabletStorageInfo* info);

}
