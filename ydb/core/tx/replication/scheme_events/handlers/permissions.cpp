#include "permissions.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>
#include <ydb/library/aclib/protos/acl/acl.pb.h>

#include <util/generic/hash.h>
#include <util/string/builder.h>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>

#include <optional>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::EEntityType;
using NKikimrReplicationSchemeEvents::EEventType;
using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrReplicationSchemeEvents::TGrantsChanges;
using NKikimrReplicationSchemeEvents::TPermissions;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

std::optional<EEntityType> FindEntityType(NKikimrSchemeOp::EPathType pathType) {
    switch (pathType) {
        case NKikimrSchemeOp::EPathTypeDir:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_DIRECTORY;
        case NKikimrSchemeOp::EPathTypeTable:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE;
        case NKikimrSchemeOp::EPathTypePersQueueGroup:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_TOPIC;
        case NKikimrSchemeOp::EPathTypeKesus:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_COORDINATION_NODE;
        case NKikimrSchemeOp::EPathTypeSequence:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_SEQUENCE;
        case NKikimrSchemeOp::EPathTypeReplication:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_ASYNC_REPLICATION;
        case NKikimrSchemeOp::EPathTypeTransfer:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_TRANSFER;
        case NKikimrSchemeOp::EPathTypeExternalTable:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_EXTERNAL_TABLE;
        case NKikimrSchemeOp::EPathTypeExternalDataSource:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_EXTERNAL_DATA_SOURCE;
        case NKikimrSchemeOp::EPathTypeView:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_VIEW;
        case NKikimrSchemeOp::EPathTypeResourcePool:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_RESOURCE_POOL;
        case NKikimrSchemeOp::EPathTypeSecret:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_SECRET;
        case NKikimrSchemeOp::EPathTypeStreamingQuery:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_STREAMING_QUERY;
        default:
            return std::nullopt;
    }
}

TString MakeUnreadableGrantsReason(const TTxEventObject& object) {
    return TStringBuilder() << "grants of " << object.GetPath() << " are not recorded or not readable";
}

TPermissions* FindPermissions(TEvent& event) {
    const auto* payloadField = event.GetDescriptor()->FindFieldByNumber(event.GetEventType());
    const auto* permissionsField = payloadField
        ? payloadField->message_type()->FindFieldByName("Permissions")
        : nullptr;
    if (!permissionsField) {
        return nullptr;
    }
    auto* payload = event.GetReflection()->MutableMessage(&event, payloadField);
    return static_cast<TPermissions*>(payload->GetReflection()->MutableMessage(payload, permissionsField));
}

std::optional<TGrantsChanges> ParseGrants(const TString& diff, const TTxEventObject& object) {
    TGrantsChanges changes;
    if (!object.HasACL() || !changes.MutableAcl()->ParseFromString(object.GetACL())) {
        return std::nullopt;
    }
    if (!diff.empty() && !changes.MutableDiff()->ParseFromString(diff)) {
        return std::nullopt;
    }
    return changes;
}

TEvent MakeDatabaseEvent(const TTxEvent& txEvent, EEventType eventType) {
    TEvent event;
    event.SetEventType(eventType);
    *event.MutableEntity() = MakeDatabaseRef(txEvent);
    return event;
}

}

void AddPermissionsOfCreatedObjects(const TTxEvent& txEvent, THandledTxEvent& handled) {
    THashMap<TString, const TTxEventObject*> objectById;
    for (const auto& object : txEvent.GetObjects()) {
        if (object.HasOwner()) {
            objectById.emplace(MakeEntityId(object.GetPathId()), &object);
        }
    }

    for (auto& event : handled.Events) {
        const auto* object = objectById.FindPtr(event.GetEntity().GetId());
        auto* permissions = object ? FindPermissions(event) : nullptr;
        if (!permissions) {
            continue;
        }
        permissions->SetOwner((*object)->GetOwner());
        if (!permissions->MutableAcl()->ParseFromString((*object)->GetACL())) {
            permissions->ClearAcl();
            handled.NotSupportedChanges.push_back(MakeUnreadableGrantsReason(**object));
        }
    }
}

THandleResult HandleModifyPermissions(const TTxEvent& txEvent) {
    if (txEvent.ObjectsSize() == 0) {
        return MakeNoObjectError(txEvent, "object with changed permissions");
    }

    const auto& object = txEvent.GetObjects(0);
    const bool isDatabase = object.GetPath() == txEvent.GetDatabase().GetPath();
    const auto entityType = FindEntityType(object.GetPathType());
    if (!isDatabase && !entityType) {
        return THandledTxEvent{.NotSupportedChanges = {
            TStringBuilder() << "permissions of path type " << static_cast<ui32>(object.GetPathType())
                             << " are not published yet"}};
    }

    THandledTxEvent handled;
    const auto& request = txEvent.GetModifyScheme().GetModifyACL();
    if (txEvent.GetIsResync() || !request.GetDiffACL().empty()) {
        if (auto changes = ParseGrants(request.GetDiffACL(), object)) {
            auto& event = handled.Events.emplace_back(isDatabase
                ? MakeDatabaseEvent(txEvent, NKikimrReplicationSchemeEvents::DATABASE_GRANTS_ALTERED)
                : MakeEvent(object, NKikimrReplicationSchemeEvents::GRANTS_ALTERED, *entityType));
            auto& altered = isDatabase ? *event.MutableDatabaseGrantsAltered() : *event.MutableGrantsAltered();
            altered.SetName(GetObjectName(object));
            *altered.MutableChanges() = std::move(*changes);
        } else {
            handled.NotSupportedChanges.push_back(MakeUnreadableGrantsReason(object));
        }
    }
    if (txEvent.GetIsResync() || !request.GetNewOwner().empty()) {
        auto& event = handled.Events.emplace_back(isDatabase
            ? MakeDatabaseEvent(txEvent, NKikimrReplicationSchemeEvents::DATABASE_OWNER_ALTERED)
            : MakeEvent(object, NKikimrReplicationSchemeEvents::OWNER_ALTERED, *entityType));
        auto& altered = isDatabase ? *event.MutableDatabaseOwnerAltered() : *event.MutableOwnerAltered();
        altered.SetName(GetObjectName(object));
        altered.MutableChanges()->SetOwner(object.HasOwner() ? object.GetOwner() : request.GetNewOwner());
    }
    return handled;
}

}
