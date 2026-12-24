#include "create_operation.h"
#include "event_builder.h"
#include "object_description.h"
#include "sensitive_fields.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_path.h>
#include <ydb/core/tx/schemeshard/schemeshard_path_describer.h>
#include <ydb/core/tx/schemeshard/schemeshard_tx_infly.h>
#include <ydb/library/login/login.h>
#include <ydb/library/login/protos/login.pb.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/ylimits.h>

#include <algorithm>
#include <iterator>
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

NKikimrScheme::TTxEventObject BuildObject(
    ETxType txType,
    TPathId pathId,
    TPathId sourcePathId,
    TSchemeShard& schemeShard)
{
    NKikimrScheme::TTxEventObject object;
    object.SetTxType(static_cast<ui32>(txType));

    const auto path = TPath::Init(pathId, &schemeShard);
    pathId.ToProto(object.MutablePathId());
    object.SetPath(path.PathString());
    object.SetPathType(path.Base()->PathType);
    if (path.Base()->DropTxId == InvalidTxId) {
        object.SetVersion(schemeShard.GetPathVersion(path).GetGeneralVersion());
    }
    if (const auto* parent = schemeShard.PathsById.FindPtr(path.Base()->ParentPathId); parent && !path.Base()->IsRoot()) {
        object.SetParentPathType((*parent)->PathType);
    }

    if (sourcePathId != InvalidPathId) {
        sourcePathId.ToProto(object.MutableSourcePathId());
        if (schemeShard.PathsById.contains(sourcePathId)) {
            object.SetSourcePath(TPath::Init(sourcePathId, &schemeShard).PathString());
        }
    }

    if (IsServiceTable(pathId, schemeShard)) {
        object.SetIsServiceTable(true);
    }
    if (IsReplicaObject(pathId, schemeShard)) {
        object.SetIsServiceObject(true);
    }
    if (IsServiceStream(*path.Base())) {
        object.SetIsServiceStream(true);
    }
    if (const auto indexType = FindIndexType(pathId, schemeShard)) {
        object.SetIndexType(*indexType);
    }
    return object;
}

NKikimrScheme::TTxEventObject BuildObjectWithPermissions(TPathId pathId, TSchemeShard& schemeShard) {
    auto object = BuildObject(TxInvalid, pathId, InvalidPathId, schemeShard);
    const auto& path = schemeShard.PathsById.at(pathId);
    object.SetOwner(path->Owner);
    object.SetACL(path->ACL);
    return object;
}

TPathId FindTargetDoneAtPropose(const NKikimrSchemeOp::TModifyScheme& modifyScheme, TSchemeShard& schemeShard) {
    switch (modifyScheme.GetOperationType()) {
        case NKikimrSchemeOp::ESchemeOpModifyACL: {
            const auto path = TPath::Resolve(modifyScheme.GetWorkingDir(), &schemeShard)
                .Dive(modifyScheme.GetModifyACL().GetName());
            return path.IsResolved() ? path.Base()->PathId : InvalidPathId;
        }
        case NKikimrSchemeOp::ESchemeOpAlterLogin:
            return schemeShard.GetCurrentSubDomainPathId();
        default:
            return InvalidPathId;
    }
}

bool DependsOnOtherObjects(NKikimrSchemeOp::EPathType pathType) {
    switch (pathType) {
        case NKikimrSchemeOp::EPathTypeExternalTable:
        case NKikimrSchemeOp::EPathTypeStreamingQuery:
        case NKikimrSchemeOp::EPathTypeTransfer:
        case NKikimrSchemeOp::EPathTypeView:
            return true;
        default:
            return false;
    }
}

bool HasListedChildren(const TPathElement& path) {
    return path.IsDirectory() || path.IsTable() || path.IsOlapStore();
}

TVector<TPathId> ListCreatedPaths(const TSchemeShard& schemeShard) {
    const auto rootPathId = schemeShard.GetCurrentSubDomainPathId();
    TVector<TPathId> listed;
    TVector<TPathId> pending = {rootPathId};
    while (!pending.empty()) {
        const auto pathId = pending.back();
        pending.pop_back();

        const auto& path = schemeShard.PathsById.at(pathId);
        const bool isRoot = pathId == rootPathId;
        if (!isRoot && (path->IsDomainRoot() || path->Dropped() || !path->IsCreateFinished())) {
            continue;
        }
        const bool isCreated = FindCreateOperation(path->PathType)
            && !schemeShard.Operations.contains(path->CreateTxId);
        if (isRoot || isCreated) {
            listed.push_back(pathId);
        }
        if (!isRoot && !HasListedChildren(*path)) {
            continue;
        }
        for (const auto& [_, childPathId] : path->GetChildren()) {
            const auto* child = schemeShard.PathsById.FindPtr(childPathId);
            if (child && (!path->IsTable() || (*child)->IsCdcStream())) {
                pending.push_back(childPathId);
            }
        }
    }
    return listed;
}

bool IsDroppedByRunningOperation(TPathId pathId, const TSchemeShard& schemeShard) {
    const auto* path = schemeShard.PathsById.FindPtr(pathId);
    return path
        && (*path)->Dropped()
        && FindCreateOperation((*path)->PathType)
        && schemeShard.GetDomainKey(pathId) == schemeShard.GetDomainKey(schemeShard.GetCurrentSubDomainPathId());
}

void AddPathsDroppedByRunningOperations(const TSchemeShard& schemeShard, TVector<TPathId>& listed) {
    THashSet<TPathId> added;
    for (const auto& [txId, operation] : schemeShard.Operations) {
        for (TSubTxId partId = 0; partId < operation->Parts.size(); ++partId) {
            const auto* txState = schemeShard.TxInFlight.FindPtr(TOperationId(txId, partId));
            if (!txState) {
                continue;
            }
            for (const auto pathId : {txState->TargetPathId, txState->SourcePathId}) {
                if (IsDroppedByRunningOperation(pathId, schemeShard) && added.insert(pathId).second) {
                    listed.push_back(pathId);
                }
            }
        }
    }
}

TPathId FindResyncSource(TPathId pathId, TSchemeShard& schemeShard) {
    const auto* table = schemeShard.ExternalTables.FindPtr(pathId);
    if (!table) {
        return InvalidPathId;
    }
    const auto source = TPath::Resolve((*table)->DataSourcePath, &schemeShard);
    return source.IsResolved() ? source.Base()->PathId : InvalidPathId;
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
            || object.GetTxType() == static_cast<ui32>(TxInvalid)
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

NKikimrScheme::TTxEvent MakeResyncTxEvent(
    NKikimrSchemeOp::EOperationType operationType,
    TPathId pathId,
    TSchemeShard& schemeShard,
    const TActorContext& ctx)
{
    NKikimrScheme::TTxEvent event;
    event.SetCreatedAtUs(ctx.Now().MicroSeconds());
    event.SetOperationType(static_cast<ui32>(operationType));
    event.MutableModifyScheme()->SetOperationType(operationType);
    *event.MutableDatabase() = BuildDatabase(pathId, schemeShard);
    return event;
}

NKikimrScheme::TTxEvent BuildResyncCreatedTxEvent(
    TPathId pathId,
    TSchemeShard& schemeShard,
    const TActorContext& ctx)
{
    const auto& path = schemeShard.PathsById.at(pathId);
    const auto operation = FindCreateOperation(path->PathType);
    Y_ENSURE(operation, "Path " << pathId << " cannot be a part of a resync");

    auto event = MakeResyncTxEvent(operation->OperationType, pathId, schemeShard, ctx);
    *event.AddObjects() = BuildObject(
        operation->TxType, pathId, FindResyncSource(pathId, schemeShard), schemeShard);
    if (path->IsCdcStream()) {
        *event.AddObjects() = BuildObject(TxCreateCdcStreamAtTable, path->ParentPathId, InvalidPathId, schemeShard);
    }
    if (path->IsTable()) {
        for (const auto& [_, childPathId] : path->GetChildren()) {
            const auto* child = schemeShard.PathsById.FindPtr(childPathId);
            if (child && (*child)->IsTableIndex() && !(*child)->Dropped() && (*child)->IsCreateFinished()) {
                *event.AddObjects() = BuildObject(TxCreateTableIndex, childPathId, InvalidPathId, schemeShard);
            }
        }
    }
    AddDescriptions(event, schemeShard, Max<ui64>(), ctx);
    return event;
}

NKikimrScheme::TTxEvent BuildResyncPermissionsTxEvent(
    TPathId pathId,
    TSchemeShard& schemeShard,
    const TActorContext& ctx)
{
    auto event = MakeResyncTxEvent(NKikimrSchemeOp::ESchemeOpModifyACL, pathId, schemeShard, ctx);
    *event.AddObjects() = BuildObjectWithPermissions(pathId, schemeShard);
    return event;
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
    if (const auto pathId = FindTargetDoneAtPropose(modifyScheme, schemeShard); pathId != InvalidPathId) {
        pathId.ToProto(request.MutableTargetPathId());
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
        object = BuildObject(txState->TxType, txState->TargetPathId, txState->SourcePathId, schemeShard);
        if (droppedServicePartIds.contains(partId)) {
            if ((*path)->IsTable()) {
                object.SetIsServiceTable(true);
            } else {
                object.SetIsServiceObject(true);
            }
        }
        if (const auto* droppedType = droppedIndexTypes.FindPtr(partId)) {
            object.SetIndexType(*droppedType);
        }
    }
    if (request.HasTargetPathId()) {
        const auto pathId = TPathId::FromProto(request.GetTargetPathId());
        if (schemeShard.PathsById.contains(pathId)) {
            *event.AddObjects() = BuildObjectWithPermissions(pathId, schemeShard);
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

TVector<NKikimrSchemeOp::TAlterLogin> ListResyncLogins(const TSchemeShard& schemeShard) {
    TVector<NKikimrSchemeOp::TAlterLogin> logins;
    TVector<NKikimrSchemeOp::TAlterLogin> memberships;
    for (const auto& [name, sid] : schemeShard.LoginProvider.Sids) {
        if (sid.Type == NLoginProto::ESidType::USER) {
            auto& user = *logins.emplace_back().MutableCreateUser();
            user.SetUser(name);
            user.SetCanLogin(sid.IsEnabled);
        } else if (sid.Type == NLoginProto::ESidType::GROUP) {
            logins.emplace_back().MutableCreateGroup()->SetGroup(name);
            for (const auto& member : sid.Members) {
                auto& membership = *memberships.emplace_back().MutableAddGroupMembership();
                membership.SetGroup(name);
                membership.SetMember(member);
            }
        }
    }
    std::move(memberships.begin(), memberships.end(), std::back_inserter(logins));
    return logins;
}

TVector<TPathId> ListResyncPaths(const TSchemeShard& schemeShard) {
    auto listed = ListCreatedPaths(schemeShard);
    AddPathsDroppedByRunningOperations(schemeShard, listed);
    std::stable_partition(listed.begin(), listed.end(), [&](TPathId pathId) {
        return !DependsOnOtherObjects(schemeShard.PathsById.at(pathId)->PathType);
    });
    return listed;
}

NKikimrScheme::TTxEvent BuildResyncLoginTxEvent(
    const NKikimrSchemeOp::TAlterLogin& login,
    TSchemeShard& schemeShard,
    const TActorContext& ctx)
{
    const auto databasePathId = schemeShard.GetCurrentSubDomainPathId();
    auto event = MakeResyncTxEvent(NKikimrSchemeOp::ESchemeOpAlterLogin, databasePathId, schemeShard, ctx);
    *event.MutableModifyScheme()->MutableAlterLogin() = login;
    *event.AddObjects() = BuildObjectWithPermissions(databasePathId, schemeShard);
    return event;
}

TVector<NKikimrScheme::TTxEvent> BuildResyncTxEvents(
    TPathId pathId,
    TSchemeShard& schemeShard,
    const TActorContext& ctx)
{
    const auto* path = schemeShard.PathsById.FindPtr(pathId);
    if (!path || (*path)->DropTxId != InvalidTxId) {
        return {};
    }

    TVector<NKikimrScheme::TTxEvent> events;
    if (pathId != schemeShard.GetCurrentSubDomainPathId()) {
        events.push_back(BuildResyncCreatedTxEvent(pathId, schemeShard, ctx));
    }
    events.push_back(BuildResyncPermissionsTxEvent(pathId, schemeShard, ctx));
    return events;
}

}
