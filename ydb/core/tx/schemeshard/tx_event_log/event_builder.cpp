#include "event_builder.h"
#include "object_description.h"
#include "sensitive_fields.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_path.h>
#include <ydb/core/tx/schemeshard/schemeshard_path_describer.h>
#include <ydb/core/tx/schemeshard/schemeshard_tx_infly.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

#include <optional>
#include <utility>

namespace NKikimr::NSchemeShard {

namespace {

constexpr TStringBuf ContinuousBackupStreamSuffix = "_continuousBackupImpl";

bool IsDirectoryLike(const TPathElement& path) {
    return path.IsDirectory() || path.IsDomainRoot();
}

bool IsDroppedByAnotherOperation(const TPathElement& path, TTxId txId) {
    return path.DropTxId != InvalidTxId && path.DropTxId != txId;
}

bool IsOperationAborted(const TOperation& operation, TSchemeShard& schemeShard) {
    for (TSubTxId partId = 0; partId < operation.Parts.size(); ++partId) {
        const auto* txState = schemeShard.FindTx(TOperationId(operation.TxId, partId));
        const auto* path = txState ? schemeShard.PathsById.FindPtr(txState->TargetPathId) : nullptr;
        if (path && IsDroppedByAnotherOperation(**path, operation.TxId)) {
            return true;
        }
    }
    return false;
}

bool IsServiceTable(TPathId pathId, const TSchemeShard& schemeShard) {
    return schemeShard.IsBackupTable(pathId) || schemeShard.PathsById.at(pathId)->IsAsyncReplica;
}

bool IsReplicaObject(TPathId pathId, const TSchemeShard& schemeShard) {
    if (const auto* topic = schemeShard.Topics.FindPtr(pathId)) {
        const auto config = (*topic)->GetTabletConfig();
        return config.GetPartitionConfig().HasMirrorFrom() || !config.GetReplicationSourceConsumer().empty();
    }
    const auto* secret = schemeShard.Secrets.FindPtr(pathId);
    return secret && (*secret)->GetMode() == NKikimrSchemeOp::TSecretDescription::READ_ONLY;
}

bool IsServiceStream(const TPathElement& path) {
    return path.IsCdcStream()
        && (path.AsyncReplication.IsDefined() || path.Name.EndsWith(ContinuousBackupStreamSuffix));
}

std::optional<NKikimrSchemeOp::EIndexType> FindIndexType(TPathId pathId, const TSchemeShard& schemeShard) {
    const auto* index = schemeShard.Indexes.FindPtr(pathId);
    return index ? std::make_optional((*index)->Type) : std::nullopt;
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
    auto result = TPathDescriber(&schemeShard, MakeTxEventDescribeRequest(pathId)).Describe(ctx);
    auto& record = *result->MutableRecord();
    if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
        return std::nullopt;
    }

    NKikimrSchemeOp::TPathDescription description;
    description.Swap(record.MutablePathDescription());
    return description;
}

bool AddDescriptions(
    NKikimrScheme::TTxEvent& event,
    TSchemeShard& schemeShard,
    ui64 maxEventBytes,
    const TActorContext& ctx)
{
    THashSet<TPathId> containers;
    for (const auto& object : event.GetObjects()) {
        const auto pathId = TPathId::FromProto(object.GetPathId());
        if (!IsDirectoryLike(*schemeShard.PathsById.at(pathId))) {
            containers.insert(pathId);
        }
    }

    ui64 eventBytes = event.ByteSizeLong();
    THashSet<TPathId> describedPathIds;
    for (auto& object : *event.MutableObjects()) {
        const auto pathId = TPathId::FromProto(object.GetPathId());
        if (object.GetIsServiceTable()
            || schemeShard.PathsById.at(pathId)->DropTxId != InvalidTxId
            || IsInsideAnyOf(pathId, containers, schemeShard)
            || !describedPathIds.insert(pathId).second)
        {
            continue;
        }
        auto description = DescribeObject(pathId, schemeShard, ctx);
        if (!description) {
            continue;
        }
        for (const auto& field : ClearTxEventDescription(*description)) {
            event.AddClearedFields(field);
        }
        object.MutableDescription()->Swap(&*description);
        eventBytes += object.GetDescription().ByteSizeLong();
        if (eventBytes > maxEventBytes) {
            return false;
        }
    }
    return true;
}

}

NKikimrScheme::TTxEventRequest BuildTxEventRequest(
    ui32 requestIndex,
    const NKikimrSchemeOp::TModifyScheme& modifyScheme,
    TTxId txId,
    const TVector<TSubTxId>& partIds,
    TSchemeShard& schemeShard)
{
    NKikimrScheme::TTxEventRequest request;
    request.SetRequestIndex(requestIndex);
    request.SetOperationType(static_cast<ui32>(modifyScheme.GetOperationType()));
    *request.MutableModifyScheme() = modifyScheme;
    for (const auto& field : ClearTxEventSecrets(*request.MutableModifyScheme())) {
        request.AddClearedFields(field);
    }
    for (const auto partId : partIds) {
        request.AddPartIds(partId);
        const auto* txState = schemeShard.FindTx(TOperationId(txId, partId));
        if (txState && IsDrop(txState->TxType)
            && (IsServiceTable(txState->TargetPathId, schemeShard)
                || IsReplicaObject(txState->TargetPathId, schemeShard)))
        {
            request.AddDroppedServicePartIds(partId);
        }
        if (txState && txState->TxType == TxDropTableIndex) {
            if (const auto type = FindIndexType(txState->TargetPathId, schemeShard)) {
                auto& index = *request.AddDroppedIndexes();
                index.SetPartId(partId);
                index.SetType(*type);
            }
        }
    }
    return request;
}

std::optional<NKikimrScheme::TTxEvent> BuildTxEvent(
    NKikimrScheme::TTxEventRequest request,
    const TOperation& operation,
    TSchemeShard& schemeShard,
    ui64 maxEventBytes,
    const TActorContext& ctx)
{
    const auto txId = operation.TxId;
    const THashSet<TSubTxId> droppedServicePartIds(
        request.GetDroppedServicePartIds().begin(), request.GetDroppedServicePartIds().end());
    THashMap<TSubTxId, NKikimrSchemeOp::EIndexType> droppedIndexTypes;
    for (const auto& index : request.GetDroppedIndexes()) {
        droppedIndexTypes.emplace(index.GetPartId(), index.GetType());
    }

    NKikimrScheme::TTxEvent event;
    event.SetTxId(ui64(txId));
    event.SetCreatedAtUs(ctx.Now().MicroSeconds());
    event.SetOperationType(request.GetOperationType());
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
        auto& object = *event.AddObjects();
        object = BuildObject(*txState, schemeShard);
        const bool isDroppedService = droppedServicePartIds.contains(partId);
        if (IsServiceTable(txState->TargetPathId, schemeShard) || (isDroppedService && (*path)->IsTable())) {
            object.SetIsServiceTable(true);
        } else if (IsReplicaObject(txState->TargetPathId, schemeShard) || isDroppedService) {
            object.SetIsServiceObject(true);
        }
        if (IsServiceStream(**path)) {
            object.SetIsServiceStream(true);
        }
        if (const auto* droppedType = droppedIndexTypes.FindPtr(partId)) {
            object.SetIndexType(*droppedType);
        } else if (const auto type = FindIndexType(txState->TargetPathId, schemeShard)) {
            object.SetIndexType(*type);
        }
    }

    if (event.ObjectsSize() > 0) {
        *event.MutableDatabase() = BuildDatabase(
            TPathId::FromProto(event.GetObjects(0).GetPathId()), schemeShard);
    }
    if (IsOperationAborted(operation, schemeShard)) {
        event.SetAborted(true);
        return event;
    }
    if (!AddDescriptions(event, schemeShard, maxEventBytes, ctx)) {
        return std::nullopt;
    }
    return event;
}

}
