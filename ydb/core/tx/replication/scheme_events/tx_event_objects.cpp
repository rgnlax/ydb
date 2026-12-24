#include "tx_event_objects.h"

#include <ydb/core/kqp/common/simple/temp_tables.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/scheme/protos/pathid.pb.h>

#include <util/generic/strbuf.h>
#include <util/string/builder.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

TString MakeEntityId(const NKikimrProto::TPathID& pathId) {
    return TStringBuilder() << pathId.GetOwnerId() << ":" << pathId.GetLocalId();
}

}

bool HasTxType(const NKikimrScheme::TTxEventObject& object, NSchemeShard::ETxType txType) {
    return object.GetTxType() == static_cast<ui32>(txType);
}

bool IsTemporaryPath(const NKikimrScheme::TTxEvent& txEvent, const TString& path) {
    return path.StartsWith(NKqp::GetSessionDirsBasePath(txEvent.GetDatabase().GetPath()) + "/");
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

NKikimrReplicationSchemeEvents::TEntityRef MakeDatabaseRef(const NKikimrScheme::TTxEvent& txEvent) {
    NKikimrReplicationSchemeEvents::TEntityRef database;
    database.SetId(MakeEntityId(txEvent.GetDatabase().GetPathId()));
    database.SetType(NKikimrReplicationSchemeEvents::ENTITY_TYPE_DATABASE);
    database.SetPath(txEvent.GetDatabase().GetPath());
    return database;
}

}
