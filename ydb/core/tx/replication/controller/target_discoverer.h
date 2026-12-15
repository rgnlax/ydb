#pragma once

#include "private_events.h"

#include <ydb/core/base/defs.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>

namespace NKikimrReplication {
    class TReplicationConfig;
}

namespace NYdb::inline Dev::NTopic {
    class TTopicDescription;
}

namespace NKikimr::NReplication::NController {

IActor* CreateTargetDiscoverer(const TActorId& parent, ui64 rid, const TActorId& proxy,
    const NKikimrReplication::TReplicationConfig& config);
IActor* CreateTargetDiscoverer(const TActorId& parent, ui64 rid, const TActorId& proxy,
    const NKikimrReplication::TReplicationConfig& config, const TString& eventsTopicPath);

void AppendIndexTargets(TVector<TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry>& targets, const TString& srcIndexPath,
    const TString& dstIndexPath, NKikimrSchemeOp::EIndexType type, const TVector<TString>& columns);

// The table target and its index targets, as discovery adds them.
TVector<TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry> ExpandTableTargets(const TString& srcPath,
    const TString& dstPath, const NYdb::NTable::TTableDescription& desc);

// Why a source topic cannot be replicated; empty if it can. The CDC-topic check needs its parent and stays in discovery.
TString CheckTopic(bool rowConsistency, const NYdb::NTopic::TTopicDescription& description, bool switchover = false);

}
