#include "resync_tx_event.h"

#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/schemeshard/tx_event_log/create_operation.h>

namespace NKikimr::NDdlGateway {

namespace {

using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

TTxEvent MakeCreateTxEvent(
    NKikimrSchemeOp::EOperationType operationType,
    const NKikimrScheme::TTxEventPath& database,
    TInstant now)
{
    TTxEvent txEvent;
    txEvent.SetCreatedAtUs(now.MicroSeconds());
    txEvent.SetOperationType(static_cast<ui32>(operationType));
    txEvent.MutableModifyScheme()->SetOperationType(operationType);
    *txEvent.MutableDatabase() = database;
    return txEvent;
}

void AddChild(TTxEvent& txEvent, const TTxEventObject& child, NSchemeShard::ETxType txType) {
    auto& object = *txEvent.AddObjects();
    object = child;
    object.SetTxType(static_cast<ui32>(txType));
}

}

TVector<TTxEvent> MakeResyncTxEvents(
    TDdlObject object,
    const NKikimrScheme::TTxEventPath& database,
    TInstant now)
{
    const auto operation = NSchemeShard::FindCreateOperation(object.Object.GetPathType());
    if (!operation) {
        return {};
    }

    TVector<TTxEvent> txEvents = {MakeCreateTxEvent(operation->OperationType, database, now)};
    for (const auto& child : object.Children) {
        if (child.GetPathType() == NKikimrSchemeOp::EPathTypeCdcStream) {
            auto txEvent = MakeCreateTxEvent(NKikimrSchemeOp::ESchemeOpCreateCdcStream, database, now);
            AddChild(txEvent, child, NSchemeShard::TxCreateCdcStream);
            AddObjectWithDescription(txEvent, object, NSchemeShard::TxCreateCdcStreamAtTable);
            txEvents.push_back(std::move(txEvent));
        }
    }

    auto& txEvent = txEvents.front();
    const auto children = std::move(object.Children);
    AddObjectWithDescription(txEvent, std::move(object), operation->TxType);
    for (const auto& child : children) {
        if (child.GetPathType() == NKikimrSchemeOp::EPathTypeTableIndex) {
            AddChild(txEvent, child, NSchemeShard::TxCreateTableIndex);
        }
    }
    return txEvents;
}

}
