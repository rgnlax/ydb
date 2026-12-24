#include "secret.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

TEvent MakeSecretEvent(const TTxEventObject& object, NKikimrReplicationSchemeEvents::EEventType type) {
    return MakeEvent(object, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_SECRET);
}

bool IsReplicatedSecret(const TTxEventObject& secret) {
    return secret.GetDescription().GetSecretDescription().GetMode() == NKikimrSchemeOp::TSecretDescription::READ_ONLY;
}

}

THandleResult HandleSecret(const TTxEvent& txEvent) {
    const auto* secret = FindObject(txEvent, NKikimrSchemeOp::EPathTypeSecret);
    if (!secret) {
        return MakeNoObjectError(txEvent, "secret");
    }
    if (IsReplicatedSecret(*secret)) {
        return THandledTxEvent{};
    }

    switch (static_cast<NSchemeShard::ETxType>(secret->GetTxType())) {
        case NSchemeShard::TxCreateSecret: {
            auto event = MakeSecretEvent(*secret, NKikimrReplicationSchemeEvents::SECRET_CREATED);
            event.MutableSecretCreated()->SetName(GetObjectName(*secret));
            return THandledTxEvent{.Events = {std::move(event)}};
        }
        case NSchemeShard::TxAlterSecret: {
            auto event = MakeSecretEvent(*secret, NKikimrReplicationSchemeEvents::SECRET_ALTERED);
            event.MutableSecretAltered()->SetName(GetObjectName(*secret));
            return THandledTxEvent{.Events = {std::move(event)}};
        }
        case NSchemeShard::TxDropSecret: {
            auto event = MakeSecretEvent(*secret, NKikimrReplicationSchemeEvents::SECRET_DROPPED);
            event.MutableSecretDropped()->SetName(GetObjectName(*secret));
            return THandledTxEvent{.Events = {std::move(event)}};
        }
        default:
            return MakeUnexpectedTxTypeError(txEvent, *secret);
    }
}

}
