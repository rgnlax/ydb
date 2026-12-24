#pragma once

#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

THandleResult HandleSequence(const NKikimrScheme::TTxEvent& txEvent);

}
