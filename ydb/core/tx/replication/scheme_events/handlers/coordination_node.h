#pragma once

#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

THandleResult HandleCoordinationNode(const NKikimrScheme::TTxEvent& txEvent);

}
