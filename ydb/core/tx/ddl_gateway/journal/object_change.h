#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>

namespace NKikimr::NDdlGateway {

enum class EObjectChange {
    Created,
    Altered,
    Dropped,
};

bool IsDropDdl(NKikimrSchemeOp::EOperationType operationType);

NSchemeShard::ETxType FindTxType(
    NKikimrSchemeOp::EOperationType operationType,
    NKikimrSchemeOp::EPathType pathType,
    EObjectChange change);

}
