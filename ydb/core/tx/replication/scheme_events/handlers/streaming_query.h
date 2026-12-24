#pragma once

#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

THandleResult HandleStreamingQuery(const NKikimrScheme::TTxEvent& txEvent);

}
