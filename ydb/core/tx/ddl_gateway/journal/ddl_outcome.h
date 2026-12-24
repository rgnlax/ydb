#pragma once

#include "ddl_object.h"

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/ddl_gateway/protos/ddl_journal.pb.h>

#include <util/datetime/base.h>
#include <util/generic/vector.h>

#include <optional>

namespace NKikimr::NDdlGateway {

std::optional<NKikimrScheme::TTxEvent> CompleteTxEvent(
    NKikimrDdlGateway::TDdlChange change,
    TVector<std::optional<TDdlObject>> objectsAfter,
    TVector<TDdlObject> createdDirectories,
    TInstant now);

}
