#pragma once

#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

THandleResult HandleCreateChangefeed(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleAlterChangefeed(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleDropChangefeed(const NKikimrScheme::TTxEvent& txEvent);

}
