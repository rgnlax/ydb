#pragma once

#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

THandleResult HandleCreateTable(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleDropTable(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleMoveTable(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleTruncateTable(const NKikimrScheme::TTxEvent& txEvent);

}
