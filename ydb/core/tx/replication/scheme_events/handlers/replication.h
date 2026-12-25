#pragma once

#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

THandleResult HandleCreateReplication(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleAlterReplication(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleDropReplication(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleCreateTransfer(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleAlterTransfer(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleDropTransfer(const NKikimrScheme::TTxEvent& txEvent);

}
