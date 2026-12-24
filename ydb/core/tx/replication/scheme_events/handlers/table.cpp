#include "column_constraints.h"
#include "index.h"
#include "table.h"
#include "table_settings.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/scheme/protos/pathid.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

bool IsCreatedTable(const TTxEventObject& object) {
    return HasTxType(object, NSchemeShard::TxCreateTable) || HasTxType(object, NSchemeShard::TxCopyTable);
}

bool HasTiering(const NKikimrSchemeOp::TPartitionConfig& config) {
    return config.TiersSize() > 0 || config.HasTieringPolicy();
}

TVector<TString> FindNotSupportedParts(const NKikimrSchemeOp::TTableDescription& table) {
    const auto hasColumnWith = [&](NKikimrSchemeOp::TColumnDescription::DefaultValueCase defaultValue) {
        return AnyOf(table.GetColumns(), [&](const auto& column) {
            return column.GetDefaultValueCase() == defaultValue;
        });
    };

    TVector<TString> parts;
    if (hasColumnWith(NKikimrSchemeOp::TColumnDescription::kDefaultFromSequence)) {
        parts.push_back("table_created does not carry sequences of columns yet");
    }
    if (hasColumnWith(NKikimrSchemeOp::TColumnDescription::kDefaultFromExpression)) {
        parts.push_back("table_created does not carry expressions of columns yet");
    }
    if (HasTiering(table.GetPartitionConfig())) {
        parts.push_back("table_created does not carry storage tiers yet");
    }
    if (table.GetPartitionConfig().ByKeyFilterPrefixesSize() > 0) {
        parts.push_back("table_created does not carry key prefix filters yet");
    }
    if (table.MultiColumnStatisticsSize() > 0) {
        parts.push_back("table_created does not carry multi-column statistics yet");
    }
    return parts;
}

NKikimrReplicationSchemeEvents::TTableDefinition MakeDefinition(const NKikimrSchemeOp::TTableDescription& table) {
    NKikimrReplicationSchemeEvents::TTableDefinition definition;
    for (const auto& description : table.GetColumns()) {
        if (description.GetIsBuildInProgress()) {
            continue;
        }
        auto& column = *definition.AddColumns();
        column.SetId(description.GetId());
        column.SetName(description.GetName());
        column.SetType(description.GetType());
        column.SetNotNull(description.GetNotNull());
        column.SetFamily(description.GetFamily());
    }
    *definition.MutablePrimaryKey() = table.GetKeyColumnNames();
    *definition.MutableSettings() = MakeTableSettings(table);
    return definition;
}

TEvent MakeTableCreated(const TTxEventObject& object) {
    auto event = MakeEvent(
        object, NKikimrReplicationSchemeEvents::TABLE_CREATED, NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);
    auto& created = *event.MutableTableCreated();
    created.SetName(GetObjectName(object));
    *created.MutableDefinition() = MakeDefinition(object.GetDescription().GetTable());
    return event;
}

TEvent MakeTableMoved(const TTxEventObject& object) {
    auto event = MakeEvent(
        object, NKikimrReplicationSchemeEvents::TABLE_MOVED, NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);
    auto& moved = *event.MutableTableMoved();
    moved.SetName(GetObjectName(object));
    *moved.MutableDefinition() = MakeDefinition(object.GetDescription().GetTable());
    auto& previous = *moved.MutablePreviousTable();
    previous.SetId(MakeEntityId(object.GetSourcePathId()));
    previous.SetType(NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);
    previous.SetPath(object.GetSourcePath());
    previous.SetPathType(object.GetPathType());
    return event;
}

TEvent MakeTableDropped(const TTxEventObject& object) {
    auto event = MakeEvent(
        object, NKikimrReplicationSchemeEvents::TABLE_DROPPED, NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);
    event.MutableTableDropped()->SetName(GetObjectName(object));
    return event;
}

void AddCreatedTable(const TTxEvent& txEvent, const TTxEventObject& object, THandledTxEvent& handled) {
    const auto& table = object.GetDescription().GetTable();
    for (auto& part : FindNotSupportedParts(table)) {
        handled.NotSupportedChanges.push_back(std::move(part));
    }
    handled.Events.push_back(MakeTableCreated(object));
    if (auto defaults = MakeLiteralDefaults(object)) {
        handled.Events.push_back(std::move(*defaults));
    }
    for (const auto& index : table.GetTableIndexes()) {
        if (!IsServiceIndex(index.GetName()) && index.GetState() == NKikimrSchemeOp::EIndexStateReady) {
            handled.Events.push_back(MakeIndexCreated(txEvent, object, index));
        }
    }
}

}

THandleResult HandleCreateTable(const TTxEvent& txEvent) {
    THandledTxEvent handled;
    for (const auto& object : txEvent.GetObjects()) {
        if (object.GetPathType() == NKikimrSchemeOp::EPathTypeColumnTable) {
            handled.NotSupportedChanges.push_back("column_table_created is not published yet");
        }
        if (!IsCreatedTable(object) || !IsMainTable(txEvent, object)) {
            continue;
        }
        if (!object.GetDescription().HasTable()) {
            return MakeNoDescriptionError(txEvent, object);
        }
        AddCreatedTable(txEvent, object, handled);
    }
    return handled;
}

THandleResult HandleDropTable(const TTxEvent& txEvent) {
    THandledTxEvent handled;
    for (const auto& object : txEvent.GetObjects()) {
        if (HasTxType(object, NSchemeShard::TxDropColumnTable)) {
            handled.NotSupportedChanges.push_back("column_table_dropped is not published yet");
        } else if (HasTxType(object, NSchemeShard::TxDropTable) && IsMainTable(txEvent, object)) {
            handled.Events.push_back(MakeTableDropped(object));
        }
    }
    return handled;
}

THandleResult HandleMoveTable(const TTxEvent& txEvent) {
    THandledTxEvent handled;
    for (const auto& object : txEvent.GetObjects()) {
        if (object.GetPathType() == NKikimrSchemeOp::EPathTypeColumnTable) {
            handled.NotSupportedChanges.push_back("events of column tables are not published yet");
        }
        if (!HasTxType(object, NSchemeShard::TxMoveTable) || !IsMainTable(txEvent, object)) {
            continue;
        }
        if (!object.GetDescription().HasTable()) {
            return MakeNoDescriptionError(txEvent, object);
        }
        if (IsTemporaryPath(txEvent, object.GetSourcePath())) {
            AddCreatedTable(txEvent, object, handled);
        } else {
            handled.Events.push_back(MakeTableMoved(object));
        }
    }
    return handled;
}

THandleResult HandleTruncateTable(const TTxEvent& txEvent) {
    const auto* table = FindMainTable(txEvent);
    if (!table) {
        return THandledTxEvent{.NotSupportedChanges = {"truncation is published only for row tables"}};
    }
    if (!table->GetDescription().HasTable()) {
        return MakeNoDescriptionError(txEvent, *table);
    }
    auto event = MakeEvent(
        *table, NKikimrReplicationSchemeEvents::TABLE_TRUNCATED, NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);
    auto& truncated = *event.MutableTableTruncated();
    truncated.SetName(GetObjectName(*table));
    truncated.SetSourceSchemaVersion(table->GetDescription().GetTable().GetTableSchemaVersion());
    return THandledTxEvent{.Events = {std::move(event)}};
}

}
