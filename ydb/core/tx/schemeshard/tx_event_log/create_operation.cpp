#include "create_operation.h"

namespace NKikimr::NSchemeShard {

std::optional<TCreateOperation> FindCreateOperation(NKikimrSchemeOp::EPathType pathType) {
    switch (pathType) {
        case NKikimrSchemeOp::EPathTypeDir:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpMkDir, TxMkDir};
        case NKikimrSchemeOp::EPathTypeTable:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreateTable, TxCreateTable};
        case NKikimrSchemeOp::EPathTypeCdcStream:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreateCdcStream, TxCreateCdcStream};
        case NKikimrSchemeOp::EPathTypePersQueueGroup:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreatePersQueueGroup, TxCreatePQGroup};
        case NKikimrSchemeOp::EPathTypeKesus:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreateKesus, TxCreateKesus};
        case NKikimrSchemeOp::EPathTypeSequence:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreateSequence, TxCreateSequence};
        case NKikimrSchemeOp::EPathTypeReplication:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreateReplication, TxCreateReplication};
        case NKikimrSchemeOp::EPathTypeTransfer:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreateTransfer, TxCreateReplication};
        case NKikimrSchemeOp::EPathTypeExternalTable:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreateExternalTable, TxCreateExternalTable};
        case NKikimrSchemeOp::EPathTypeExternalDataSource:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreateExternalDataSource, TxCreateExternalDataSource};
        case NKikimrSchemeOp::EPathTypeView:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreateView, TxCreateView};
        case NKikimrSchemeOp::EPathTypeResourcePool:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreateResourcePool, TxCreateResourcePool};
        case NKikimrSchemeOp::EPathTypeSecret:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreateSecret, TxCreateSecret};
        case NKikimrSchemeOp::EPathTypeStreamingQuery:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreateStreamingQuery, TxCreateStreamingQuery};
        case NKikimrSchemeOp::EPathTypeColumnStore:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreateColumnStore, TxCreateOlapStore};
        case NKikimrSchemeOp::EPathTypeColumnTable:
            return TCreateOperation{NKikimrSchemeOp::ESchemeOpCreateColumnTable, TxCreateColumnTable};
        default:
            return std::nullopt;
    }
}

}
