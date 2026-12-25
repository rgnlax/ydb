#include "ddl_outcome.h"
#include "object_change.h"

#include <ydb/core/protos/index_builder.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/schemeshard/tx_event_log/object_description.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NDdlGateway {

namespace {

using NKikimrDdlGateway::TDdlTarget;
using NKikimrSchemeOp::TModifyScheme;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

NKikimrSchemeOp::EOperationType GetOperationType(const TTxEvent& txEvent) {
    return txEvent.GetModifyScheme().GetOperationType();
}

std::optional<EObjectChange> FindObjectChange(
    const TTxEvent& txEvent,
    const TDdlTarget& target,
    const std::optional<TDdlObject>& after)
{
    const auto& before = target.GetObjectBefore();
    const bool isSameObject = target.HasObjectBefore()
        && after
        && TPathId::FromProto(before.GetPathId()) == TPathId::FromProto(after->Object.GetPathId());
    if (IsDropDdl(GetOperationType(txEvent))) {
        return target.HasObjectBefore() && !isSameObject
            ? std::make_optional(EObjectChange::Dropped)
            : std::nullopt;
    }
    if (isSameObject) {
        return before.GetVersion() != after->Object.GetVersion()
            ? std::make_optional(EObjectChange::Altered)
            : std::nullopt;
    }
    return after && after->CreateTxId == txEvent.GetTxId()
        ? std::make_optional(EObjectChange::Created)
        : std::nullopt;
}

bool IsTableChildDdl(const TModifyScheme& modifyScheme) {
    switch (modifyScheme.GetOperationType()) {
        case NKikimrSchemeOp::ESchemeOpApplyIndexBuild:
            return !modifyScheme.GetApplyIndexBuild().GetIndexName().empty();
        case NKikimrSchemeOp::ESchemeOpDropIndex:
        case NKikimrSchemeOp::ESchemeOpMoveIndex:
        case NKikimrSchemeOp::ESchemeOpCreateCdcStream:
        case NKikimrSchemeOp::ESchemeOpAlterCdcStream:
        case NKikimrSchemeOp::ESchemeOpDropCdcStream:
            return true;
        default:
            return false;
    }
}

bool AreColumnsApplied(const TModifyScheme& modifyScheme, const NKikimrSchemeOp::TTableDescription& table) {
    const auto findColumn = [&](const TString& name) {
        return FindIfPtr(table.GetColumns(), [&](const auto& column) {
            return column.GetName() == name;
        });
    };
    return AllOf(modifyScheme.GetInitiateColumnBuild().column(), [&](const auto& built) {
        const auto* column = findColumn(built.GetColumnName());
        return column && !column->GetIsBuildInProgress();
    }) && AllOf(modifyScheme.GetAlterTable().GetColumns(), [&](const auto& requested) {
        const auto* column = findColumn(requested.GetName());
        return column && (!requested.GetNotNull() || column->GetNotNull());
    });
}

void AddObject(TTxEvent& txEvent, TTxEventObject object, EObjectChange change) {
    const auto txType = FindTxType(GetOperationType(txEvent), object.GetPathType(), change);
    if (txType != NSchemeShard::TxInvalid) {
        object.SetTxType(static_cast<ui32>(txType));
    }
    *txEvent.AddObjects() = std::move(object);
}

void AddDroppedObject(TTxEvent& txEvent, TTxEventObject object) {
    object.ClearVersion();
    AddObject(txEvent, std::move(object), EObjectChange::Dropped);
}

void AddDescribedObject(TTxEvent& txEvent, TDdlObject described, EObjectChange change) {
    if (change == EObjectChange::Created && described.CreateStep) {
        txEvent.SetPlanStep(described.CreateStep);
    }
    if (!described.Object.GetIsServiceTable()) {
        for (const auto& field : NSchemeShard::ClearTxEventDescription(described.Description)) {
            txEvent.AddClearedFields(field);
        }
        *described.Object.MutableDescription() = std::move(described.Description);
    }
    AddObject(txEvent, std::move(described.Object), change);
}

template <typename TObjects, typename TOtherObjects>
TVector<TTxEventObject> FindMissingObjects(const TObjects& objects, const TOtherObjects& otherObjects) {
    TVector<TTxEventObject> missing;
    for (const auto& object : objects) {
        const auto pathId = TPathId::FromProto(object.GetPathId());
        const bool isFound = AnyOf(otherObjects, [&](const auto& other) {
            return TPathId::FromProto(other.GetPathId()) == pathId;
        });
        if (!isFound) {
            missing.push_back(object);
        }
    }
    return missing;
}

struct TChildChanges {
    TVector<TTxEventObject> Dropped;
    TVector<TTxEventObject> Altered;
    TVector<TTxEventObject> Created;
};

bool IsReady(const TTxEventObject& child, const TDdlObject& table) {
    return child.GetPathType() != NKikimrSchemeOp::EPathTypeTableIndex
        || AnyOf(table.Description.GetTable().GetTableIndexes(), [&](const auto& index) {
            return index.GetLocalPathId() == child.GetPathId().GetLocalId()
                && index.GetState() == NKikimrSchemeOp::EIndexStateReady;
        });
}

TChildChanges FindChildChanges(const TDdlTarget& target, const TDdlObject& table) {
    TChildChanges changes{
        .Dropped = FindMissingObjects(target.GetChildrenBefore(), table.Children),
        .Altered = {},
        .Created = FindMissingObjects(table.Children, target.GetChildrenBefore()),
    };
    EraseIf(changes.Created, [&](const TTxEventObject& child) {
        return !IsReady(child, table);
    });
    return changes;
}

TVector<TTxEventObject> SelectChildren(
    const TString& tablePath,
    const TVector<TString>& names,
    TVector<TTxEventObject> children)
{
    EraseIf(children, [&](const TTxEventObject& child) {
        return !AnyOf(names, [&](const TString& name) {
            return child.GetPath() == tablePath + "/" + name;
        });
    });
    return children;
}

TChildChanges FindMovedIndex(
    const TString& tablePath,
    const NKikimrSchemeOp::TMoveIndex& move,
    TChildChanges changes)
{
    auto created = SelectChildren(tablePath, {move.GetDstPath()}, std::move(changes.Created));
    if (created.empty()) {
        return {};
    }

    auto& moved = created.front();
    moved.SetSourcePath(tablePath + "/" + move.GetSrcPath());
    const auto source = SelectChildren(tablePath, {move.GetSrcPath()}, changes.Dropped);
    if (!source.empty()) {
        *moved.MutableSourcePathId() = source.front().GetPathId();
    }
    return {
        .Dropped = SelectChildren(tablePath, {move.GetDstPath()}, std::move(changes.Dropped)),
        .Altered = {},
        .Created = std::move(created),
    };
}

TChildChanges FindRequestedChildChanges(const TTxEvent& txEvent, const TDdlTarget& target, const TDdlObject& table) {
    const auto& modifyScheme = txEvent.GetModifyScheme();
    const auto& tablePath = table.Object.GetPath();
    auto changes = FindChildChanges(target, table);
    TChildChanges requested;
    switch (modifyScheme.GetOperationType()) {
        case NKikimrSchemeOp::ESchemeOpApplyIndexBuild:
            requested.Created = SelectChildren(
                tablePath, {modifyScheme.GetApplyIndexBuild().GetIndexName()}, std::move(changes.Created));
            break;
        case NKikimrSchemeOp::ESchemeOpDropIndex:
            requested.Dropped = SelectChildren(
                tablePath, {modifyScheme.GetDropIndex().GetIndexName()}, std::move(changes.Dropped));
            break;
        case NKikimrSchemeOp::ESchemeOpMoveIndex:
            return FindMovedIndex(tablePath, modifyScheme.GetMoveIndex(), std::move(changes));
        case NKikimrSchemeOp::ESchemeOpCreateCdcStream:
            requested.Created = SelectChildren(
                tablePath,
                {modifyScheme.GetCreateCdcStream().GetStreamDescription().GetName()},
                std::move(changes.Created));
            break;
        case NKikimrSchemeOp::ESchemeOpAlterCdcStream:
            if (FindObjectChange(txEvent, target, table) == EObjectChange::Altered) {
                requested.Altered = SelectChildren(
                    tablePath, {modifyScheme.GetAlterCdcStream().GetStreamName()}, table.Children);
            }
            break;
        case NKikimrSchemeOp::ESchemeOpDropCdcStream: {
            const auto& names = modifyScheme.GetDropCdcStream().GetStreamName();
            requested.Dropped = SelectChildren(
                tablePath, TVector<TString>(names.begin(), names.end()), std::move(changes.Dropped));
            break;
        }
        default:
            break;
    }
    return requested;
}

void AddChildren(TTxEvent& txEvent, TChildChanges changes) {
    for (auto& child : changes.Dropped) {
        AddDroppedObject(txEvent, std::move(child));
    }
    for (auto& child : changes.Altered) {
        AddObject(txEvent, std::move(child), EObjectChange::Altered);
    }
    for (auto& child : changes.Created) {
        AddObject(txEvent, std::move(child), EObjectChange::Created);
    }
}

void RestoreInitialScan(
    const NKikimrSchemeOp::TCdcStreamDescription& requested,
    NKikimrSchemeOp::TPathDescription& description)
{
    if (requested.GetState() != NKikimrSchemeOp::ECdcStreamStateScan) {
        return;
    }
    for (auto& stream : *description.MutableTable()->MutableCdcStreams()) {
        if (stream.GetName() == requested.GetName()) {
            stream.SetState(requested.GetState());
        }
    }
}

void AddTableWithChildren(TTxEvent& txEvent, const TDdlTarget& target, TDdlObject table) {
    auto changes = FindRequestedChildChanges(txEvent, target, table);
    if (changes.Dropped.empty() && changes.Altered.empty() && changes.Created.empty()) {
        return;
    }
    RestoreInitialScan(txEvent.GetModifyScheme().GetCreateCdcStream().GetStreamDescription(), table.Description);
    AddDescribedObject(txEvent, std::move(table), EObjectChange::Altered);
    AddChildren(txEvent, std::move(changes));
}

void AddTarget(TTxEvent& txEvent, const TDdlTarget& target, std::optional<TDdlObject> after) {
    const auto change = FindObjectChange(txEvent, target, after);
    if (!change) {
        return;
    }
    if (*change == EObjectChange::Dropped) {
        return AddDroppedObject(txEvent, target.GetObjectBefore());
    }
    if (after->Description.HasTable() && !AreColumnsApplied(txEvent.GetModifyScheme(), after->Description.GetTable())) {
        return;
    }
    auto children = *change == EObjectChange::Created
        ? TChildChanges{.Dropped = {}, .Altered = {}, .Created = after->Children}
        : FindChildChanges(target, *after);
    AddDescribedObject(txEvent, std::move(*after), *change);
    AddChildren(txEvent, std::move(children));
}

void AddMovedTable(
    TTxEvent& txEvent,
    const TDdlTarget& source,
    const TDdlTarget& destination,
    std::optional<TDdlObject> after)
{
    if (after && source.HasObjectBefore()) {
        after->Object.SetSourcePath(source.GetObjectBefore().GetPath());
        *after->Object.MutableSourcePathId() = source.GetObjectBefore().GetPathId();
    }
    AddTarget(txEvent, destination, std::move(after));
}

}

std::optional<TTxEvent> CompleteTxEvent(
    NKikimrDdlGateway::TDdlChange change,
    TVector<std::optional<TDdlObject>> objectsAfter,
    TVector<TDdlObject> createdDirectories,
    TInstant now)
{
    TTxEvent txEvent = std::move(*change.MutableTxEvent());
    txEvent.SetCreatedAtUs(now.MicroSeconds());
    for (auto& directory : createdDirectories) {
        directory.Object.SetTxType(static_cast<ui32>(NSchemeShard::TxMkDir));
        *txEvent.AddObjects() = std::move(directory.Object);
    }

    const bool isMove = GetOperationType(txEvent) == NKikimrSchemeOp::ESchemeOpMoveTable;
    const bool isChildDdl = IsTableChildDdl(txEvent.GetModifyScheme());
    if (isMove && change.TargetsSize() == 2) {
        AddMovedTable(txEvent, change.GetTargets(0), change.GetTargets(1), std::move(objectsAfter.at(1)));
    } else {
        for (size_t index = 0; index < change.TargetsSize(); ++index) {
            const auto& target = change.GetTargets(index);
            auto& after = objectsAfter.at(index);
            if (!isChildDdl) {
                AddTarget(txEvent, target, std::move(after));
            } else if (after) {
                AddTableWithChildren(txEvent, target, std::move(*after));
            }
        }
    }

    if (txEvent.ObjectsSize() == createdDirectories.size()) {
        return std::nullopt;
    }
    return txEvent;
}

}
