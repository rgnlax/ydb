#pragma once

#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

THandleResult HandleAlterLogin(const NKikimrScheme::TTxEvent& txEvent);

}
