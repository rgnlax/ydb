#include "ddl_outcome.h"

#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>
#include <ydb/core/tx/schemeshard/tx_event_log/object_description.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>

namespace NKikimr::NDdlGateway {

namespace {

using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;
using NSchemeShard::ETxType;

enum class EObjectChange {
    None,
    Created,
    Altered,
    Dropped,
};

bool IsIndexImplTable(NKikimrSchemeOp::EPathSubType pathSubType) {
    switch (pathSubType) {
        case NKikimrSchemeOp::EPathSubTypeSyncIndexImplTable:
        case NKikimrSchemeOp::EPathSubTypeAsyncIndexImplTable:
        case NKikimrSchemeOp::EPathSubTypeVectorKmeansTreeIndexImplTable:
        case NKikimrSchemeOp::EPathSubTypeFulltextIndexImplTable:
        case NKikimrSchemeOp::EPathSubTypeJsonIndexImplTable:
            return true;
        default:
            return false;
    }
}

bool IsServiceTable(const NKikimrSchemeOp::TTableDescription& table) {
    return table.GetIsBackup()
        || table.GetReplicationConfig().GetMode() == NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY;
}

EObjectChange FindObjectChange(
    ui64 txId,
    const NKikimrDdlGateway::TDdlTarget& target,
    const std::optional<TDdlObject>& after)
{
    if (!after) {
        return target.HasObjectBefore() ? EObjectChange::Dropped : EObjectChange::None;
    }

    const auto& before = target.GetObjectBefore();
    const bool isSameObject = target.HasObjectBefore()
        && TPathId::FromProto(before.GetPathId()) == TPathId::FromProto(after->Object.GetPathId());
    if (!isSameObject) {
        return after->CreateTxId == txId ? EObjectChange::Created : EObjectChange::None;
    }
    return before.GetVersion() != after->Object.GetVersion() ? EObjectChange::Altered : EObjectChange::None;
}

ETxType FindTxType(const TTxEvent& txEvent, const TTxEventObject& object, EObjectChange change) {
    if (object.GetPathType() == NKikimrSchemeOp::EPathTypeTable) {
        switch (change) {
            case EObjectChange::Created:
                return NSchemeShard::TxCreateTable;
            case EObjectChange::Dropped:
                return NSchemeShard::TxDropTable;
            case EObjectChange::Altered:
            case EObjectChange::None:
                return NSchemeShard::TxAlterTable;
        }
    }
    return NSchemeShard::ConvertToTxType(
        static_cast<NKikimrSchemeOp::EOperationType>(txEvent.GetOperationType()));
}

void KeepNewIndexes(const NKikimrDdlGateway::TDdlTarget& target, TVector<TTxEventObject>& indexes) {
    EraseIf(indexes, [&](const TTxEventObject& index) {
        const auto pathId = TPathId::FromProto(index.GetPathId());
        return AnyOf(target.GetIndexPathIdsBefore(), [&](const auto& before) {
            return TPathId::FromProto(before) == pathId;
        });
    });
}

bool IsIndexBuild(const TTxEvent& txEvent) {
    return txEvent.GetOperationType() == static_cast<ui32>(NKikimrSchemeOp::ESchemeOpApplyIndexBuild);
}

bool IsIndexBuildApplied(const TTxEvent& txEvent, EObjectChange change, const std::optional<TDdlObject>& table) {
    if (change != EObjectChange::Altered) {
        return false;
    }
    const auto& indexName = txEvent.GetModifyScheme().GetApplyIndexBuild().GetIndexName();
    return indexName.empty() || AnyOf(table->Indexes, [&](const TTxEventObject& index) {
        return index.GetPath() == table->Object.GetPath() + "/" + indexName;
    });
}

void AddObject(TTxEvent& txEvent, TTxEventObject object, EObjectChange change) {
    if (const auto txType = FindTxType(txEvent, object, change); txType != NSchemeShard::TxInvalid) {
        object.SetTxType(static_cast<ui32>(txType));
    }
    *txEvent.AddObjects() = std::move(object);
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
    for (auto& index : described.Indexes) {
        *txEvent.AddObjects() = std::move(index);
    }
}

}

TDdlObject ParseDdlObject(const NKikimrScheme::TEvDescribeSchemeResult& result) {
    const auto& description = result.GetPathDescription();
    const auto& self = description.GetSelf();

    TDdlObject described;
    TPathId(self.GetSchemeshardId(), self.GetPathId()).ToProto(described.Object.MutablePathId());
    described.Object.SetPath(result.GetPath());
    described.Object.SetPathType(self.GetPathType());
    described.Object.SetVersion(self.GetVersion().GetGeneralVersion());
    if (IsIndexImplTable(self.GetPathSubType())) {
        described.Object.SetParentPathType(NKikimrSchemeOp::EPathTypeTableIndex);
    }
    if (description.HasTable() && IsServiceTable(description.GetTable())) {
        described.Object.SetIsServiceTable(true);
    }
    for (const auto& index : description.GetTable().GetTableIndexes()) {
        auto& object = described.Indexes.emplace_back();
        TPathId(index.GetPathOwnerId(), index.GetLocalPathId()).ToProto(object.MutablePathId());
        object.SetPath(TStringBuilder() << result.GetPath() << "/" << index.GetName());
        object.SetPathType(NKikimrSchemeOp::EPathTypeTableIndex);
        object.SetParentPathType(NKikimrSchemeOp::EPathTypeTable);
        object.SetTxType(static_cast<ui32>(NSchemeShard::TxCreateTableIndex));
    }
    described.CreateTxId = self.GetCreateTxId();
    described.CreateStep = self.GetCreateStep();
    described.Description = description;
    return described;
}

std::optional<TTxEvent> CompleteTxEvent(
    NKikimrDdlGateway::TDdlChange change,
    TVector<std::optional<TDdlObject>> objectsAfter,
    TInstant now)
{
    TTxEvent txEvent = std::move(*change.MutableTxEvent());
    txEvent.SetCreatedAtUs(now.MicroSeconds());

    for (size_t index = 0; index < change.TargetsSize(); ++index) {
        auto& target = *change.MutableTargets(index);
        auto& after = objectsAfter.at(index);
        if (after) {
            KeepNewIndexes(target, after->Indexes);
        }
        const auto objectChange = FindObjectChange(txEvent.GetTxId(), target, after);
        if (IsIndexBuild(txEvent) && !IsIndexBuildApplied(txEvent, objectChange, after)) {
            continue;
        }
        switch (objectChange) {
            case EObjectChange::None:
                break;
            case EObjectChange::Created:
            case EObjectChange::Altered:
                AddDescribedObject(txEvent, std::move(*after), objectChange);
                break;
            case EObjectChange::Dropped:
                target.MutableObjectBefore()->ClearVersion();
                AddObject(txEvent, std::move(*target.MutableObjectBefore()), objectChange);
                break;
        }
    }

    if (txEvent.ObjectsSize() == 0) {
        return std::nullopt;
    }
    return txEvent;
}

}
