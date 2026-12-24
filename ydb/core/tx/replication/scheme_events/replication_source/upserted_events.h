#pragma once

#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>

namespace NKikimr::NReplication::NSchemeEvents {

bool ConvertCreatedToUpserted(NKikimrReplicationSchemeEvents::TEvent& event);

}
