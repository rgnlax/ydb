#include "event_builder.h"
#include "sensitive_fields.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_path.h>
#include <ydb/core/tx/schemeshard/schemeshard_path_describer.h>
#include <ydb/core/tx/schemeshard/schemeshard_tx_infly.h>

#include <util/generic/hash_set.h>

#include <optional>
#include <utility>

namespace NKikimr::NSchemeShard {

namespace {

bool IsDirectoryLike(const TPathElement& path) {
    return path.IsDirectory() || path.IsDomainRoot();
}

bool IsDroppedByAnotherOperation(const TPathElement& path, TTxId txId) {
    return path.DropTxId != InvalidTxId && path.DropTxId != txId;
}

bool IsInsideAnyOf(TPathId pathId, const THashSet<TPathId>& containers, const TSchemeShard& schemeShard) {
    const auto* path = schemeShard.PathsById.FindPtr(pathId);
    while (path && !(*path)->IsRoot()) {
        const auto parentPathId = (*path)->ParentPathId;
        if (containers.contains(parentPathId)) {
            return true;
        }
        path = schemeShard.PathsById.FindPtr(parentPathId);
    }
    return false;
}

NKikimrScheme::TTxEventObject BuildObject(const TTxState& txState, TSchemeShard& schemeShard) {
    NKikimrScheme::TTxEventObject object;
    object.SetTxType(static_cast<ui32>(txState.TxType));

    const auto path = TPath::Init(txState.TargetPathId, &schemeShard);
    txState.TargetPathId.ToProto(object.MutablePathId());
    object.SetPath(path.PathString());
    object.SetPathType(path.Base()->PathType);
    if (path.Base()->DropTxId == InvalidTxId) {
        object.SetVersion(schemeShard.GetPathVersion(path).GetGeneralVersion());
    }
    if (const auto* parent = schemeShard.PathsById.FindPtr(path.Base()->ParentPathId); parent && !path.Base()->IsRoot()) {
        object.SetParentPathType((*parent)->PathType);
    }

    if (txState.SourcePathId != InvalidPathId) {
        txState.SourcePathId.ToProto(object.MutableSourcePathId());
        if (schemeShard.PathsById.contains(txState.SourcePathId)) {
            object.SetSourcePath(TPath::Init(txState.SourcePathId, &schemeShard).PathString());
        }
    }
    return object;
}

NKikimrScheme::TTxEventPath BuildDatabase(TPathId objectPathId, TSchemeShard& schemeShard) {
    NKikimrScheme::TTxEventPath database;
    schemeShard.GetDomainKey(objectPathId).ToProto(database.MutablePathId());
    database.SetPath(TPath::Init(objectPathId, &schemeShard).GetDomainPathString());
    return database;
}

std::optional<NKikimrSchemeOp::TPathDescription> DescribeObject(
    TPathId pathId,
    TSchemeShard& schemeShard,
    const TActorContext& ctx)
{
    NKikimrSchemeOp::TDescribePath params;
    params.SetSchemeshardId(pathId.OwnerId);
    params.SetPathId(pathId.LocalPathId);
    params.SetReturnPartitioningInfo(false);
    auto& options = *params.MutableOptions();
    options.SetReturnPartitioningInfo(false);
    options.SetReturnChildren(false);
    options.SetShowPrivateTable(true);

    auto result = TPathDescriber(&schemeShard, std::move(params)).Describe(ctx);
    auto& record = *result->MutableRecord();
    if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
        return std::nullopt;
    }

    NKikimrSchemeOp::TPathDescription description;
    description.Swap(record.MutablePathDescription());
    description.ClearSelf();
    description.ClearChildren();
    description.ClearTablePartitions();
    description.ClearTablePartitionStats();
    description.ClearTablePartitionMetrics();
    description.ClearTableStats();
    description.ClearTabletMetrics();
    description.ClearBackupProgress();
    description.ClearLastBackupResult();
    description.ClearDomainDescription();
    description.ClearAbandonedTenantsSchemeShards();
    return description;
}

void AddDescriptions(NKikimrScheme::TTxEvent& event, TSchemeShard& schemeShard, const TActorContext& ctx) {
    THashSet<TPathId> containers;
    for (const auto& object : event.GetObjects()) {
        const auto pathId = TPathId::FromProto(object.GetPathId());
        if (!IsDirectoryLike(*schemeShard.PathsById.at(pathId))) {
            containers.insert(pathId);
        }
    }

    THashSet<TPathId> describedPathIds;
    for (auto& object : *event.MutableObjects()) {
        const auto pathId = TPathId::FromProto(object.GetPathId());
        if (schemeShard.PathsById.at(pathId)->DropTxId != InvalidTxId
            || IsInsideAnyOf(pathId, containers, schemeShard)
            || !describedPathIds.insert(pathId).second)
        {
            continue;
        }
        auto description = DescribeObject(pathId, schemeShard, ctx);
        if (!description) {
            continue;
        }
        for (const auto& field : ClearTxEventSecrets(*description)) {
            event.AddClearedFields(field);
        }
        object.MutableDescription()->Swap(&*description);
    }
}

}

NKikimrScheme::TTxEventRequest BuildTxEventRequest(
    ui32 requestIndex,
    const NKikimrSchemeOp::TModifyScheme& modifyScheme,
    const TVector<TSubTxId>& partIds)
{
    NKikimrScheme::TTxEventRequest request;
    request.SetRequestIndex(requestIndex);
    *request.MutableModifyScheme() = modifyScheme;
    for (const auto& field : ClearTxEventSecrets(*request.MutableModifyScheme())) {
        request.AddClearedFields(field);
    }
    for (const auto partId : partIds) {
        request.AddPartIds(partId);
    }
    return request;
}

NKikimrScheme::TTxEvent BuildTxEvent(
    NKikimrScheme::TTxEventRequest request,
    TTxId txId,
    TSchemeShard& schemeShard,
    const TActorContext& ctx)
{
    NKikimrScheme::TTxEvent event;
    event.SetTxId(ui64(txId));
    event.SetCreatedAtUs(ctx.Now().MicroSeconds());
    event.SetOperationType(static_cast<ui32>(request.GetModifyScheme().GetOperationType()));
    event.MutableModifyScheme()->Swap(request.MutableModifyScheme());
    event.MutableClearedFields()->Swap(request.MutableClearedFields());

    for (const TSubTxId partId : request.GetPartIds()) {
        const auto* txState = schemeShard.FindTx(TOperationId(txId, partId));
        if (!txState || txState->Cancel) {
            continue;
        }
        const auto* path = schemeShard.PathsById.FindPtr(txState->TargetPathId);
        if (!path) {
            continue;
        }
        if (txState->PlanStep != InvalidStepId) {
            event.SetPlanStep(ui64(txState->PlanStep));
        }
        if (IsDroppedByAnotherOperation(**path, txId)) {
            event.SetAborted(true);
        }
        *event.AddObjects() = BuildObject(*txState, schemeShard);
    }

    if (event.ObjectsSize() > 0) {
        *event.MutableDatabase() = BuildDatabase(
            TPathId::FromProto(event.GetObjects(0).GetPathId()), schemeShard);
    }
    if (!event.GetAborted()) {
        AddDescriptions(event, schemeShard, ctx);
    }
    return event;
}

}
