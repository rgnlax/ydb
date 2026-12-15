#pragma once

#include "replication.h"

#include <ydb/core/scheme_object_events/protos/events.pb.h>

namespace NKikimrReplication {
    class TSchemaChange;
}

namespace NKikimr::NReplication::NController {

struct TSchemaChangeDstAlterSettings {
    ui64 TxId = 0;
    ui64 IndexDropTxId = 0;
    bool StopBeforeTableChange = false;
    bool GlobalConsistency = false;
    TString IndexName;
    ui64 SnapshotTxId = 0;
    bool CancelIndex = false;
    ui64 IndexPathId = 0;
    bool RequireIndexEvent = false;
    TString IndexEventIssue;
    std::shared_ptr<const NKikimrSchemeObjectEvents::TEvent> IndexEvent;
    std::shared_ptr<const NKikimrSchemeObjectEvents::TEvent> ChangefeedEvent;
    ui64 ChangefeedPathId = 0;
    THashMap<TString, ui64> SequencePathIds;
    TPathId ReplicationPathId;
    TString Database;
    TString DstPath;
};

// Reconciles an OLTP replica table with a complete source schema snapshot.
IActor* CreateSchemaChangeDstAlterer(
    const TActorId& parent,
    ui64 schemeShardId,
    ui64 rid,
    ui64 tid,
    TReplication::ETargetKind kind,
    const TPathId& dstPathId,
    const NKikimrReplication::TSchemaChange& desiredSchema,
    const TSchemaChangeDstAlterSettings& settings = {});

}
