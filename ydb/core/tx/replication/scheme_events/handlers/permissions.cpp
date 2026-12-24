#include "permissions.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>
#include <ydb/library/aclib/protos/acl/acl.pb.h>

#include <util/string/builder.h>

#include <optional>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::EEntityType;
using NKikimrReplicationSchemeEvents::EEventType;
using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrReplicationSchemeEvents::TGrantsChanges;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

std::optional<EEntityType> FindEntityType(NKikimrSchemeOp::EPathType pathType) {
    switch (pathType) {
        case NKikimrSchemeOp::EPathTypeDir:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_DIRECTORY;
        case NKikimrSchemeOp::EPathTypeTable:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE;
        case NKikimrSchemeOp::EPathTypeTableIndex:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_INDEX;
        case NKikimrSchemeOp::EPathTypeCdcStream:
            return NKikimrReplicationSchemeEvents::ENTITY_TYPE_CHANGEFEED;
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

bool IsDatabase(const TTxEvent& txEvent, const TTxEventObject& object) {
    return object.GetPath() == txEvent.GetDatabase().GetPath();
}

std::optional<TGrantsChanges> ParseGrants(const TTxEvent& txEvent, const TTxEventObject& object) {
    TGrantsChanges changes;
    const auto& diff = txEvent.GetModifyScheme().GetModifyACL().GetDiffACL();
    if (!diff.empty() && !changes.MutableDiff()->ParseFromString(diff)) {
        return std::nullopt;
    }
    if (!changes.MutableAcl()->ParseFromString(object.GetACL())) {
        return std::nullopt;
    }
    return changes;
}

TError MakeInvalidPermissionsError(const TTxEvent& txEvent, const TTxEventObject& object) {
    return {
        Ydb::StatusIds::INTERNAL_ERROR,
        TStringBuilder() << "Tx event " << txEvent.GetSeqNo() << " has invalid permissions of " << object.GetPath(),
    };
}

TEvent MakeObjectEvent(const TTxEventObject& object, EEntityType entityType, EEventType eventType) {
    return MakeEvent(object, eventType, entityType);
}

TEvent MakeDatabaseEvent(const TTxEvent& txEvent, EEventType eventType) {
    TEvent event;
    event.SetEventType(eventType);
    *event.MutableEntity() = MakeDatabaseRef(txEvent);
    return event;
}

}

THandleResult HandleModifyPermissions(const TTxEvent& txEvent) {
    if (txEvent.ObjectsSize() == 0) {
        return MakeNoObjectError(txEvent, "object with changed permissions");
    }
    const auto& object = txEvent.GetObjects(0);
    if (object.GetIsServiceStream()) {
        return THandledTxEvent{};
    }

    const bool isDatabase = IsDatabase(txEvent, object);
    const auto entityType = FindEntityType(object.GetPathType());
    if (!isDatabase && !entityType) {
        return THandledTxEvent{.NotSupportedChanges = {
            TStringBuilder() << "permissions of path type " << static_cast<ui32>(object.GetPathType())
                             << " are not published yet"}};
    }

    THandledTxEvent handled;
    const auto& request = txEvent.GetModifyScheme().GetModifyACL();
    const bool areGrantsChanged = txEvent.GetIsResync() || !request.GetDiffACL().empty();
    if (areGrantsChanged && !object.HasACL()) {
        handled.NotSupportedChanges.push_back("the full list of grants is not recorded");
    } else if (areGrantsChanged) {
        auto changes = ParseGrants(txEvent, object);
        if (!changes) {
            return MakeInvalidPermissionsError(txEvent, object);
        }
        auto& event = handled.Events.emplace_back(isDatabase
            ? MakeDatabaseEvent(txEvent, NKikimrReplicationSchemeEvents::DATABASE_GRANTS_ALTERED)
            : MakeObjectEvent(object, *entityType, NKikimrReplicationSchemeEvents::GRANTS_ALTERED));
        auto& altered = isDatabase ? *event.MutableDatabaseGrantsAltered() : *event.MutableGrantsAltered();
        altered.SetName(GetObjectName(object));
        *altered.MutableChanges() = std::move(*changes);
    }

    const auto& owner = txEvent.GetIsResync() ? object.GetOwner() : request.GetNewOwner();
    if (!owner.empty()) {
        auto& event = handled.Events.emplace_back(isDatabase
            ? MakeDatabaseEvent(txEvent, NKikimrReplicationSchemeEvents::DATABASE_OWNER_ALTERED)
            : MakeObjectEvent(object, *entityType, NKikimrReplicationSchemeEvents::OWNER_ALTERED));
        auto& altered = isDatabase ? *event.MutableDatabaseOwnerAltered() : *event.MutableOwnerAltered();
        altered.SetName(GetObjectName(object));
        altered.MutableChanges()->SetOwner(owner);
    }
    return handled;
}

}
