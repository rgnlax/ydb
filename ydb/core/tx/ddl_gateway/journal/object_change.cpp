#include "object_change.h"

#include <ydb/core/protos/schemeshard/operations.pb.h>

namespace NKikimr::NDdlGateway {

namespace {

using NSchemeShard::ETxType;

ETxType FindIndexTxType(NKikimrSchemeOp::EOperationType operationType, EObjectChange change) {
    switch (change) {
        case EObjectChange::Created:
            return operationType == NKikimrSchemeOp::ESchemeOpMoveIndex
                || operationType == NKikimrSchemeOp::ESchemeOpMoveTable
                ? NSchemeShard::TxMoveTableIndex
                : NSchemeShard::TxCreateTableIndex;
        case EObjectChange::Altered:
            return NSchemeShard::TxAlterTableIndex;
        case EObjectChange::Dropped:
            return NSchemeShard::TxDropTableIndex;
    }
}

ETxType FindStreamTxType(EObjectChange change) {
    switch (change) {
        case EObjectChange::Created:
            return NSchemeShard::TxCreateCdcStream;
        case EObjectChange::Altered:
            return NSchemeShard::TxAlterCdcStream;
        case EObjectChange::Dropped:
            return NSchemeShard::TxDropCdcStream;
    }
}

ETxType FindTableTxType(NKikimrSchemeOp::EOperationType operationType) {
    switch (operationType) {
        case NKikimrSchemeOp::ESchemeOpCreateIndexedTable:
            return NSchemeShard::TxCreateTable;
        case NKikimrSchemeOp::ESchemeOpApplyIndexBuild:
            return NSchemeShard::TxFinalizeBuildIndex;
        case NKikimrSchemeOp::ESchemeOpDropIndex:
            return NSchemeShard::TxDropTableIndexAtMainTable;
        case NKikimrSchemeOp::ESchemeOpMoveIndex:
            return NSchemeShard::TxUpdateMainTableOnIndexMove;
        case NKikimrSchemeOp::ESchemeOpCreateCdcStream:
            return NSchemeShard::TxCreateCdcStreamAtTable;
        case NKikimrSchemeOp::ESchemeOpAlterCdcStream:
            return NSchemeShard::TxAlterCdcStreamAtTable;
        case NKikimrSchemeOp::ESchemeOpDropCdcStream:
            return NSchemeShard::TxDropCdcStreamAtTable;
        default:
            return NSchemeShard::ConvertToTxType(operationType);
    }
}

ETxType FindColumnTableTxType(NKikimrSchemeOp::EOperationType operationType) {
    switch (operationType) {
        case NKikimrSchemeOp::ESchemeOpAlterTable:
            return NSchemeShard::TxAlterColumnTable;
        case NKikimrSchemeOp::ESchemeOpDropTable:
            return NSchemeShard::TxDropColumnTable;
        default:
            return NSchemeShard::ConvertToTxType(operationType);
    }
}

ETxType FindAlterTxType(NKikimrSchemeOp::EOperationType operationType) {
    switch (operationType) {
        case NKikimrSchemeOp::ESchemeOpCreateExternalTable:
            return NSchemeShard::TxAlterExternalTable;
        case NKikimrSchemeOp::ESchemeOpCreateExternalDataSource:
            return NSchemeShard::TxAlterExternalDataSource;
        case NKikimrSchemeOp::ESchemeOpCreateSecret:
            return NSchemeShard::TxAlterSecret;
        case NKikimrSchemeOp::ESchemeOpCreateStreamingQuery:
            return NSchemeShard::TxAlterStreamingQuery;
        default:
            return NSchemeShard::ConvertToTxType(operationType);
    }
}

}

bool IsDropDdl(NKikimrSchemeOp::EOperationType operationType) {
    const auto txType = NSchemeShard::ConvertToTxType(operationType);
    return txType != NSchemeShard::TxInvalid && NSchemeShard::IsDrop(txType);
}

ETxType FindTxType(
    NKikimrSchemeOp::EOperationType operationType,
    NKikimrSchemeOp::EPathType pathType,
    EObjectChange change)
{
    switch (pathType) {
        case NKikimrSchemeOp::EPathTypeTableIndex:
            return FindIndexTxType(operationType, change);
        case NKikimrSchemeOp::EPathTypeCdcStream:
            return FindStreamTxType(change);
        case NKikimrSchemeOp::EPathTypeTable:
            return FindTableTxType(operationType);
        case NKikimrSchemeOp::EPathTypeColumnTable:
            return FindColumnTableTxType(operationType);
        default:
            return change == EObjectChange::Altered
                ? FindAlterTxType(operationType)
                : NSchemeShard::ConvertToTxType(operationType);
    }
}

}
