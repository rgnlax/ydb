#pragma once

#include <util/generic/string.h>
#include <util/system/types.h>

namespace NActors {
    class IActor;
}

namespace NKikimr::NReplication::NSchemeEvents {

NActors::IActor* CreateSchemeEventsSender(
    ui64 journalTabletId,
    ui64 schemeShardId,
    const TString& database,
    const TString& topicPath);

}
