#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>

namespace NKikimr::NDdlGateway {

enum class EObjectChange {
    None,
    Created,
    Altered,
    Dropped,
};

NSchemeShard::ETxType FindTxType(
    NKikimrSchemeOp::EOperationType operationType,
    NKikimrSchemeOp::EPathType pathType,
    EObjectChange change);

}
