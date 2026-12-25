#include "coordination_node.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>
#include <ydb/public/api/protos/ydb_coordination.pb.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

TEvent MakeNodeEvent(const TTxEventObject& object, NKikimrReplicationSchemeEvents::EEventType type) {
    return MakeEvent(object, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_COORDINATION_NODE);
}

}

THandleResult HandleCoordinationNode(const TTxEvent& txEvent) {
    const auto* node = FindObject(txEvent, NKikimrSchemeOp::EPathTypeKesus);
    if (!node) {
        return MakeNoObjectError(txEvent, "coordination node");
    }

    switch (static_cast<NSchemeShard::ETxType>(node->GetTxType())) {
        case NSchemeShard::TxCreateKesus: {
            if (!node->GetDescription().HasKesus()) {
                return MakeNoDescriptionError(txEvent, *node);
            }
            auto event = MakeNodeEvent(*node, NKikimrReplicationSchemeEvents::COORDINATION_NODE_CREATED);
            auto& created = *event.MutableCoordinationNodeCreated();
            created.SetName(GetObjectName(*node));
            *created.MutableDefinition() = node->GetDescription().GetKesus().GetConfig();
            return THandledTxEvent{.Events = {std::move(event)}};
        }
        case NSchemeShard::TxAlterKesus: {
            auto event = MakeNodeEvent(*node, NKikimrReplicationSchemeEvents::COORDINATION_NODE_ALTERED);
            auto& altered = *event.MutableCoordinationNodeAltered();
            altered.SetName(GetObjectName(*node));
            *altered.MutableChanges() = txEvent.GetModifyScheme().GetKesus().GetConfig();
            return THandledTxEvent{.Events = {std::move(event)}};
        }
        case NSchemeShard::TxDropKesus: {
            auto event = MakeNodeEvent(*node, NKikimrReplicationSchemeEvents::COORDINATION_NODE_DROPPED);
            event.MutableCoordinationNodeDropped()->SetName(GetObjectName(*node));
            return THandledTxEvent{.Events = {std::move(event)}};
        }
        default:
            return MakeUnexpectedTxTypeError(txEvent, *node);
    }
}

}
