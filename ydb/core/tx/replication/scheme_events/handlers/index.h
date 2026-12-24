#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

bool IsServiceIndex(const TString& name);

NKikimrReplicationSchemeEvents::TEvent MakeIndexCreated(
    const NKikimrScheme::TTxEvent& txEvent,
    const NKikimrScheme::TTxEventObject& table,
    const NKikimrSchemeOp::TIndexDescription& index);

NKikimrReplicationSchemeEvents::TEvent MakeIndexDropped(
    const NKikimrScheme::TTxEvent& txEvent,
    const NKikimrScheme::TTxEventObject& index);

THandleResult HandleAlterIndexTable(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleApplyIndexBuild(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleMoveIndex(const NKikimrScheme::TTxEvent& txEvent);
THandleResult HandleDropIndex(const NKikimrScheme::TTxEvent& txEvent);

}
