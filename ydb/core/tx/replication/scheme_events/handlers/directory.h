#pragma once

#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

TVector<NKikimrReplicationSchemeEvents::TEvent> MakeCreatedDirectories(const NKikimrScheme::TTxEvent& txEvent);

THandleResult HandleOnlyDirectories(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleRemoveDirectory(const NKikimrScheme::TTxEvent& txEvent);

}
