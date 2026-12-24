#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>

#include <util/generic/vector.h>

namespace NKikimr::NDdlGateway {

struct TDdlObject {
    NKikimrScheme::TTxEventObject Object;
    TVector<NKikimrScheme::TTxEventObject> Children;
    NKikimrSchemeOp::TPathDescription Description;
    TPathId DatabasePathId;
    ui64 ParentLocalPathId = 0;
    ui64 CreateTxId = 0;
    ui64 CreateStep = 0;
};

TDdlObject ParseDdlObject(const NKikimrScheme::TEvDescribeSchemeResult& result);

void AddObjectWithDescription(
    NKikimrScheme::TTxEvent& txEvent,
    TDdlObject described,
    NSchemeShard::ETxType txType);

}
