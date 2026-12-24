#pragma once

#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

void AddPermissionsOfCreatedObjects(const NKikimrScheme::TTxEvent& txEvent, THandledTxEvent& handled);

THandleResult HandleModifyPermissions(const NKikimrScheme::TTxEvent& txEvent);

}
