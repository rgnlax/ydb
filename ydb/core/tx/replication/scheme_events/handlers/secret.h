#pragma once

#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

THandleResult HandleSecret(const NKikimrScheme::TTxEvent& txEvent);

}
