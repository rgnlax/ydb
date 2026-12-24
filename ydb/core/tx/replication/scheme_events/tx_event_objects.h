#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/replication/scheme_events/clients/call_result.h>
#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>

#include <util/generic/strbuf.h>
#include <util/generic/string.h>

namespace NKikimr::NReplication::NSchemeEvents {

TString MakeEntityId(const NKikimrProto::TPathID& pathId);
bool HasTxType(const NKikimrScheme::TTxEventObject& object, NSchemeShard::ETxType txType);
bool IsMainTable(const NKikimrScheme::TTxEvent& txEvent, const NKikimrScheme::TTxEventObject& object);
const NKikimrScheme::TTxEventObject* FindMainTable(const NKikimrScheme::TTxEvent& txEvent);
bool IsServicePath(const NKikimrScheme::TTxEvent& txEvent, TStringBuf path);
bool IsTemporaryPath(const NKikimrScheme::TTxEvent& txEvent, const TString& path);
const NKikimrScheme::TTxEventObject* FindObject(
    const NKikimrScheme::TTxEvent& txEvent,
    NKikimrSchemeOp::EPathType pathType);
TError MakeNoObjectError(const NKikimrScheme::TTxEvent& txEvent, TStringBuf objectName);
TError MakeNoDescriptionError(const NKikimrScheme::TTxEvent& txEvent, const NKikimrScheme::TTxEventObject& object);
TError MakeUnexpectedTxTypeError(const NKikimrScheme::TTxEvent& txEvent, const NKikimrScheme::TTxEventObject& object);
TString GetObjectName(const NKikimrScheme::TTxEventObject& object);

NKikimrReplicationSchemeEvents::TEntityRef MakeEntityRef(
    const NKikimrScheme::TTxEventObject& object,
    NKikimrReplicationSchemeEvents::EEntityType type);

const NKikimrScheme::TTxEventObject* FindParent(
    const NKikimrScheme::TTxEvent& txEvent,
    const NKikimrScheme::TTxEventObject& child);

NKikimrReplicationSchemeEvents::TEntityRef MakeTableRefOf(
    const NKikimrScheme::TTxEvent& txEvent,
    const NKikimrScheme::TTxEventObject& child);

NKikimrReplicationSchemeEvents::TEvent MakeEvent(
    const NKikimrScheme::TTxEventObject& object,
    NKikimrReplicationSchemeEvents::EEventType eventType,
    NKikimrReplicationSchemeEvents::EEntityType entityType);

NKikimrReplicationSchemeEvents::TEntityRef MakeDatabaseRef(const NKikimrScheme::TTxEvent& txEvent);

}
