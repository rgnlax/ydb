#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/ddl_gateway/protos/ddl_journal.pb.h>

#include <util/datetime/base.h>
#include <util/generic/vector.h>

#include <optional>

namespace NKikimr::NDdlGateway {

struct TDdlObject {
    NKikimrScheme::TTxEventObject Object;
    TVector<NKikimrScheme::TTxEventObject> Indexes;
    NKikimrSchemeOp::TPathDescription Description;
    ui64 CreateTxId = 0;
    ui64 CreateStep = 0;
};

TDdlObject ParseDdlObject(const NKikimrScheme::TEvDescribeSchemeResult& result);

std::optional<NKikimrScheme::TTxEvent> CompleteTxEvent(
    NKikimrDdlGateway::TDdlChange change,
    TVector<std::optional<TDdlObject>> objectsAfter,
    TInstant now);

}
