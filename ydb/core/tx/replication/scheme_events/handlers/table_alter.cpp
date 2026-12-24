#include "column_constraints.h"
#include "index.h"
#include "table_alter.h"
#include "table_settings.h"

#include <ydb/core/protos/compaction.pb.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TColumnConstraintChanges;
using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrReplicationSchemeEvents::TPrimaryKeyChanges;
using NKikimrReplicationSchemeEvents::TTableChanges;
using NKikimrReplicationSchemeEvents::TTableSettings;
using NKikimrSchemeOp::TColumnDescription;
using NKikimrSchemeOp::TTableDescription;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

template <typename TItems>
auto FindByName(const TItems& items, const TString& name) {
    return FindIfPtr(items, [&](const auto& item) {
        return item.GetName() == name;
    });
}

bool IsServiceStep(const TColumnDescription& column) {
    return column.GetIsBuildInProgress() || column.GetSetNotNullInProgress();
}

bool HasConstraint(const TColumnDescription& column) {
    const bool isNew = column.HasType();
    return HasDefaultChange(column) || (isNew ? column.GetNotNull() : column.HasNotNull());
}

TTableSettings MakeChangedSettings(const TTableDescription& request, const TTableDescription& table) {
    auto settings = MakeTableSettings(request);
    if (request.GetPartitionConfig().HasNamedCompactionPolicy()) {
        *settings.MutableCompactionPolicy() = table.GetPartitionConfig().GetCompactionPolicy();
    }
    for (auto& family : *settings.MutableColumnFamilies()) {
        const auto* described = FindByName(table.GetPartitionConfig().GetColumnFamilies(), family.GetName());
        if (!family.HasId() && described) {
            family.SetId(described->GetId());
        }
    }
    return settings;
}

TVector<TString> FindNotCarriedChanges(const TTableDescription& request) {
    const auto& config = request.GetPartitionConfig();
    TVector<TString> changes;
    if (config.TiersSize() > 0 || config.HasTieringPolicy()) {
        changes.push_back("table_altered does not carry storage tiers yet");
    }
    if (config.ByKeyFilterPrefixesSize() > 0 || config.DropByKeyFilterPrefixLengthsSize() > 0) {
        changes.push_back("table_altered does not carry key prefix filters yet");
    }
    if (config.HasExecutorCacheSize() || config.HasEnableEraseCache() || config.HasTxReadSizeLimit()
        || config.HasKeepSnapshotTimeout())
    {
        changes.push_back("table_altered does not carry low-level partition settings");
    }
    if (request.MultiColumnStatisticsSize() > 0 || request.DropMultiColumnStatisticsSize() > 0) {
        changes.push_back("statistics_created, statistics_dropped are not published yet");
    }
    if (AnyOf(request.GetColumns(), [](const auto& column) { return !IsDefaultCarried(column); })) {
        changes.push_back("generated columns are not published yet");
    }
    return changes;
}

void AddColumnChange(
    const TColumnDescription& requested,
    const TColumnDescription& described,
    const TTableDescription& table,
    TTableChanges& tableChanges,
    TColumnConstraintChanges& constraintChanges)
{
    if (HasConstraint(requested)) {
        *constraintChanges.AddColumns() = MakeConstraint(requested, described, table);
        if (!requested.HasType() && requested.GetNotNull()) {
            constraintChanges.SetValidateNotNull(true);
        }
    } else if (requested.HasType()) {
        auto& column = *tableChanges.AddAddedColumns();
        column.SetId(described.GetId());
        column.SetName(described.GetName());
        column.SetType(described.GetType());
        column.SetNotNull(described.GetNotNull());
        column.SetFamily(described.GetFamily());
    }
    if (!requested.HasType() && (requested.HasFamily() || requested.HasFamilyName())) {
        (*tableChanges.MutableChangedFamilies())[requested.GetName()] = described.GetFamily();
    }
}

TPrimaryKeyChanges MakePrimaryKeyChanges(const TTableDescription& request) {
    TPrimaryKeyChanges changes;
    *changes.MutablePrimaryKey() = request.GetKeyColumnNames();
    changes.SetPreviousPrimaryKeySize(CountIf(request.GetKeyColumnNames(), [&](const TString& name) {
        return !FindByName(request.GetColumns(), name);
    }));
    return changes;
}

bool IsMigrationOfLocalIndex(const NKikimrSchemeOp::TModifyScheme& modifyScheme) {
    return modifyScheme.GetInternal() && modifyScheme.GetAlterTable().TableIndexesSize() > 0;
}

TEvent MakeTableEvent(const TTxEventObject& table, NKikimrReplicationSchemeEvents::EEventType type) {
    return MakeEvent(table, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);
}

void AddIndexEvents(const TTxEvent& txEvent, const TTxEventObject& table, THandledTxEvent& handled) {
    for (const auto& object : txEvent.GetObjects()) {
        if (HasTxType(object, NSchemeShard::TxDropTableIndex)) {
            handled.Events.push_back(MakeIndexDropped(txEvent, object));
        } else if (HasTxType(object, NSchemeShard::TxCreateTableIndex)) {
            const auto& indexes = table.GetDescription().GetTable().GetTableIndexes();
            if (const auto* index = FindByName(indexes, GetObjectName(object))) {
                handled.Events.push_back(MakeIndexCreated(txEvent, table, *index));
            }
        }
    }
}

}

THandleResult HandleAlterTable(const TTxEvent& txEvent) {
    if (FindObject(txEvent, NKikimrSchemeOp::EPathTypeColumnTable)) {
        return THandledTxEvent{.NotSupportedChanges = {"column_table_altered is not published yet"}};
    }
    const auto* object = FindMainTable(txEvent);
    if (!object && IsMigrationOfLocalIndex(txEvent.GetModifyScheme())) {
        return THandledTxEvent{};
    }
    if (!object) {
        return HandleAlterIndexTable(txEvent);
    }
    if (!object->GetDescription().HasTable()) {
        return MakeNoDescriptionError(txEvent, *object);
    }

    const auto& request = txEvent.GetModifyScheme().GetAlterTable();
    const auto& table = object->GetDescription().GetTable();
    TTableChanges tableChanges;
    TColumnConstraintChanges constraintChanges;
    for (const auto& column : request.GetColumns()) {
        if (IsServiceStep(column) || !IsDefaultCarried(column)) {
            continue;
        }
        const auto* described = FindByName(table.GetColumns(), column.GetName());
        if (!described) {
            return MakeNoDescriptionError(txEvent, *object);
        }
        AddColumnChange(column, *described, table, tableChanges, constraintChanges);
    }
    for (const auto& column : request.GetDropColumns()) {
        tableChanges.AddDroppedColumns(column.GetName());
    }
    if (auto settings = MakeChangedSettings(request, table); settings.ByteSizeLong() > 0) {
        tableChanges.MutableSettings()->Swap(&settings);
    }

    THandledTxEvent handled{.NotSupportedChanges = FindNotCarriedChanges(request)};
    if (tableChanges.ByteSizeLong() > 0) {
        auto event = MakeTableEvent(*object, NKikimrReplicationSchemeEvents::TABLE_ALTERED);
        event.MutableTableAltered()->SetName(GetObjectName(*object));
        event.MutableTableAltered()->MutableChanges()->Swap(&tableChanges);
        handled.Events.push_back(std::move(event));
    }
    if (constraintChanges.ColumnsSize() > 0) {
        handled.Events.push_back(MakeConstraintsChanged(*object, std::move(constraintChanges)));
    }
    if (request.KeyColumnNamesSize() > 0) {
        auto event = MakeTableEvent(*object, NKikimrReplicationSchemeEvents::PRIMARY_KEY_EXTENDED);
        event.MutablePrimaryKeyExtended()->SetName(GetObjectName(*object));
        *event.MutablePrimaryKeyExtended()->MutableChanges() = MakePrimaryKeyChanges(request);
        handled.Events.push_back(std::move(event));
    }
    AddIndexEvents(txEvent, *object, handled);
    return handled;
}

}
