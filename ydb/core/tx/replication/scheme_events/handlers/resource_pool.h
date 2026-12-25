#pragma once

#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

THandleResult HandleCreateResourcePool(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleAlterResourcePool(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleDropResourcePool(const NKikimrScheme::TTxEvent& txEvent);

}
