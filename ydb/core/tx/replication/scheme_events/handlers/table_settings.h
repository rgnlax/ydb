#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>

namespace NKikimr::NReplication::NSchemeEvents {

NKikimrReplicationSchemeEvents::TTableSettings MakeTableSettings(const NKikimrSchemeOp::TTableDescription& table);

}
