#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/handler.h>

#include <optional>

namespace NKikimr::NReplication::NSchemeEvents {

using TColumnConstraint = NKikimrReplicationSchemeEvents::TColumnConstraintChanges::TColumn;

bool HasDefaultChange(const NKikimrSchemeOp::TColumnDescription& column);
bool IsDefaultCarried(const NKikimrSchemeOp::TColumnDescription& column);

TColumnConstraint MakeConstraint(
    const NKikimrSchemeOp::TColumnDescription& requested,
    const NKikimrSchemeOp::TColumnDescription& described,
    const NKikimrSchemeOp::TTableDescription& table);

NKikimrReplicationSchemeEvents::TEvent MakeConstraintsChanged(
    const NKikimrScheme::TTxEventObject& table,
    NKikimrReplicationSchemeEvents::TColumnConstraintChanges changes);

std::optional<NKikimrReplicationSchemeEvents::TEvent> MakeLiteralDefaults(const NKikimrScheme::TTxEventObject& table);

THandleResult HandleApplyColumnBuild(const NKikimrScheme::TTxEvent& txEvent);

}
