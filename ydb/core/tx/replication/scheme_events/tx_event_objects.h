#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>

#include <util/generic/string.h>

namespace NKikimr::NReplication::NSchemeEvents {

TString MakeEntityId(const NKikimrProto::TPathID& pathId);
bool HasTxType(const NKikimrScheme::TTxEventObject& object, NSchemeShard::ETxType txType);
bool IsTemporaryPath(const NKikimrScheme::TTxEvent& txEvent, const TString& path);
TString GetObjectName(const NKikimrScheme::TTxEventObject& object);

NKikimrReplicationSchemeEvents::TEntityRef MakeEntityRef(
    const NKikimrScheme::TTxEventObject& object,
    NKikimrReplicationSchemeEvents::EEntityType type);

NKikimrReplicationSchemeEvents::TEntityRef MakeDatabaseRef(const NKikimrScheme::TTxEvent& txEvent);

}
