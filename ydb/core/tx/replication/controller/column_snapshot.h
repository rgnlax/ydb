#pragma once

#include "replication.h"

namespace NKikimr::NReplication::NController {

struct TColumnReplica {
    TPathId Source;
    ui64 CreateTxId = 0;
    TString SrcPath;
    TString DstPath;
    ui64 DstPathId = 0;
};

IActor* CreateColumnSnapshotWorker(const TActorId& controller, const TReplication::TPtr& replication,
    ui64 targetId, const TColumnReplica& table);
IActor* CreateColumnSessionCloser(const TActorId& controller, ui64 replicationId, ui64 targetId,
    const TPathId& source, const TString& sessionId);

}
