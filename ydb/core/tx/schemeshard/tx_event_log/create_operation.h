#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>

#include <optional>

namespace NKikimr::NSchemeShard {

struct TCreateOperation {
    NKikimrSchemeOp::EOperationType OperationType;
    ETxType TxType;
};

std::optional<TCreateOperation> FindCreateOperation(NKikimrSchemeOp::EPathType pathType);

}
