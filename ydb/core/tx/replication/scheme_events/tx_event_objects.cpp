#include "tx_event_objects.h"

#include <ydb/core/kqp/common/simple/temp_tables.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/scheme/protos/pathid.pb.h>

#include <util/generic/algorithm.h>
#include <util/generic/is_in.h>
#include <util/generic/strbuf.h>
#include <util/string/builder.h>

namespace NKikimr::NReplication::NSchemeEvents {

TString MakeEntityId(const NKikimrProto::TPathID& pathId) {
    return TStringBuilder() << pathId.GetOwnerId() << ":" << pathId.GetLocalId();
}

bool HasTxType(const NKikimrScheme::TTxEventObject& object, NSchemeShard::ETxType txType) {
    return object.GetTxType() == static_cast<ui32>(txType);
}

bool IsMainTable(const NKikimrScheme::TTxEvent& txEvent, const NKikimrScheme::TTxEventObject& object) {
    return object.GetPathType() == NKikimrSchemeOp::EPathTypeTable
        && object.GetParentPathType() != NKikimrSchemeOp::EPathTypeTableIndex
        && !object.GetIsServiceTable()
        && !IsTemporaryPath(txEvent, object.GetPath());
}

const NKikimrScheme::TTxEventObject* FindMainTable(const NKikimrScheme::TTxEvent& txEvent) {
    return FindIfPtr(txEvent.GetObjects(), [&](const auto& object) {
        return IsMainTable(txEvent, object);
    });
}

bool IsServicePath(const NKikimrScheme::TTxEvent& txEvent, TStringBuf path) {
    if (!path.SkipPrefix(txEvent.GetDatabase().GetPath()) || !path.SkipPrefix("/")) {
        return false;
    }
    return IsIn({".metadata", ".sys", ".tmp", ".backups"}, path.Before('/'));
}

bool IsTemporaryPath(const NKikimrScheme::TTxEvent& txEvent, const TString& path) {
    return path.StartsWith(NKqp::GetSessionDirsBasePath(txEvent.GetDatabase().GetPath()) + "/");
}

const NKikimrScheme::TTxEventObject* FindObject(
    const NKikimrScheme::TTxEvent& txEvent,
    NKikimrSchemeOp::EPathType pathType)
{
    return FindIfPtr(txEvent.GetObjects(), [&](const auto& object) {
        return object.GetPathType() == pathType;
    });
}

TError MakeNoObjectError(const NKikimrScheme::TTxEvent& txEvent, TStringBuf objectName) {
    return {
        Ydb::StatusIds::INTERNAL_ERROR,
        TStringBuilder() << "Tx event " << txEvent.GetSeqNo() << " has no " << objectName,
    };
}

TError MakeNoDescriptionError(const NKikimrScheme::TTxEvent& txEvent, const NKikimrScheme::TTxEventObject& object) {
    return {
        Ydb::StatusIds::INTERNAL_ERROR,
        TStringBuilder() << "Tx event " << txEvent.GetSeqNo() << " does not describe " << object.GetPath(),
    };
}

TError MakeUnexpectedTxTypeError(const NKikimrScheme::TTxEvent& txEvent, const NKikimrScheme::TTxEventObject& object) {
    return {
        Ydb::StatusIds::INTERNAL_ERROR,
        TStringBuilder() << "Tx event " << txEvent.GetSeqNo() << " has unexpected type " << object.GetTxType()
                         << " of a part for " << object.GetPath(),
    };
}

TString GetObjectName(const NKikimrScheme::TTxEventObject& object) {
    return TString(TStringBuf(object.GetPath()).RAfter('/'));
}

NKikimrReplicationSchemeEvents::TEntityRef MakeEntityRef(
    const NKikimrScheme::TTxEventObject& object,
    NKikimrReplicationSchemeEvents::EEntityType type)
{
    NKikimrReplicationSchemeEvents::TEntityRef entity;
    entity.SetId(MakeEntityId(object.GetPathId()));
    entity.SetType(type);
    entity.SetPath(object.GetPath());
    entity.SetPathType(object.GetPathType());
    if (object.HasVersion()) {
        entity.SetVersion(object.GetVersion());
    }
    return entity;
}

const NKikimrScheme::TTxEventObject* FindParent(
    const NKikimrScheme::TTxEvent& txEvent,
    const NKikimrScheme::TTxEventObject& child)
{
    const auto parentPath = TStringBuf(child.GetPath()).RBefore('/');
    return FindIfPtr(txEvent.GetObjects(), [&](const auto& object) {
        return object.GetPath() == parentPath;
    });
}

NKikimrReplicationSchemeEvents::TEntityRef MakeTableRefOf(
    const NKikimrScheme::TTxEvent& txEvent,
    const NKikimrScheme::TTxEventObject& child)
{
    if (const auto* table = FindParent(txEvent, child)) {
        return MakeEntityRef(*table, NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);
    }

    NKikimrReplicationSchemeEvents::TEntityRef reference;
    reference.SetType(NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);
    reference.SetPath(TString(TStringBuf(child.GetPath()).RBefore('/')));
    return reference;
}

NKikimrReplicationSchemeEvents::TEvent MakeEvent(
    const NKikimrScheme::TTxEventObject& object,
    NKikimrReplicationSchemeEvents::EEventType eventType,
    NKikimrReplicationSchemeEvents::EEntityType entityType)
{
    NKikimrReplicationSchemeEvents::TEvent event;
    event.SetEventType(eventType);
    *event.MutableEntity() = MakeEntityRef(object, entityType);
    return event;
}

NKikimrReplicationSchemeEvents::TEntityRef MakeDatabaseRef(const NKikimrScheme::TTxEvent& txEvent) {
    NKikimrReplicationSchemeEvents::TEntityRef database;
    database.SetId(MakeEntityId(txEvent.GetDatabase().GetPathId()));
    database.SetType(NKikimrReplicationSchemeEvents::ENTITY_TYPE_DATABASE);
    database.SetPath(txEvent.GetDatabase().GetPath());
    return database;
}

}
