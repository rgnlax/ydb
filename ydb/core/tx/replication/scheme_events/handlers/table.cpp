#include "index.h"
#include "table.h"

#include <ydb/core/protos/compaction.pb.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/follower_group.pb.h>
#include <ydb/core/protos/table_metrics_settings.pb.h>
#include <ydb/core/scheme/protos/pathid.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>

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
    if (hasColumnWith(NKikimrSchemeOp::TColumnDescription::kDefaultFromLiteral)) {
        parts.push_back("table_created does not carry DEFAULT of columns yet");
    }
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

NKikimrReplicationSchemeEvents::TTableSettings MakeTableSettings(const NKikimrSchemeOp::TTableDescription& table) {
    NKikimrReplicationSchemeEvents::TTableSettings settings;
    const auto& config = table.GetPartitionConfig();
    if (config.HasPartitioningPolicy()) {
        *settings.MutablePartitioningPolicy() = config.GetPartitioningPolicy();
    }
    if (config.HasEnableFilterByKey()) {
        settings.SetEnableFilterByKey(config.GetEnableFilterByKey());
    }
    if (config.HasFollowerCount()) {
        settings.SetFollowerCount(config.GetFollowerCount());
    }
    if (config.HasCrossDataCenterFollowerCount()) {
        settings.SetCrossDataCenterFollowerCount(config.GetCrossDataCenterFollowerCount());
    }
    *settings.MutableFollowerGroups() = config.GetFollowerGroups();
    for (const auto& family : config.GetColumnFamilies()) {
        auto& columnFamily = *settings.AddColumnFamilies();
        columnFamily = family;
        columnFamily.ClearRoom();
        columnFamily.ClearIsNamedTier();
    }
    if (config.HasCompactionPolicy()) {
        *settings.MutableCompactionPolicy() = config.GetCompactionPolicy();
    }
    if (table.HasTTLSettings()) {
        *settings.MutableTTLSettings() = table.GetTTLSettings();
    }
    if (table.HasDetailedMetricsSettings()) {
        *settings.MutableDetailedMetricsSettings() = table.GetDetailedMetricsSettings();
    }
    return settings;
}

TEvent MakeTableCreated(const TTxEventObject& object) {
    auto event = MakeEvent(
        object, NKikimrReplicationSchemeEvents::TABLE_CREATED, NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);

    const auto& table = object.GetDescription().GetTable();
    auto& created = *event.MutableTableCreated();
    created.SetName(GetObjectName(object));
    auto& definition = *created.MutableDefinition();
    for (const auto& description : table.GetColumns()) {
        auto& column = *definition.AddColumns();
        column.SetId(description.GetId());
        column.SetName(description.GetName());
        column.SetType(description.GetType());
        column.SetNotNull(description.GetNotNull());
        column.SetFamily(description.GetFamily());
    }
    *definition.MutablePrimaryKey() = table.GetKeyColumnNames();
    *definition.MutableSettings() = MakeTableSettings(table);
    return event;
}

TEvent MakeTableDropped(const TTxEventObject& object) {
    auto event = MakeEvent(
        object, NKikimrReplicationSchemeEvents::TABLE_DROPPED, NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);
    event.MutableTableDropped()->SetName(GetObjectName(object));
    return event;
}

THandledTxEvent MakeNotSupported(const TString& change) {
    return {.NotSupportedChanges = {change}};
}

}

THandleResult HandleCreateTable(const TTxEvent& txEvent) {
    THandledTxEvent handled;
    for (const auto& object : txEvent.GetObjects()) {
        if (!IsCreatedTable(object) || !IsMainTable(txEvent, object)) {
            continue;
        }
        if (!object.GetDescription().HasTable()) {
            return MakeNoDescriptionError(txEvent, object);
        }
        const auto& table = object.GetDescription().GetTable();
        for (auto& part : FindNotSupportedParts(table)) {
            handled.NotSupportedChanges.push_back(std::move(part));
        }
        handled.Events.push_back(MakeTableCreated(object));
        for (const auto& index : table.GetTableIndexes()) {
            handled.Events.push_back(MakeIndexCreated(txEvent, object, index));
        }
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
    const bool isCreatedFromQuery = AnyOf(txEvent.GetObjects(), [&](const auto& object) {
        return IsTemporaryPath(txEvent, object.GetSourcePath());
    });
    return isCreatedFromQuery
        ? MakeNotSupported("table_created is not published yet for CREATE TABLE AS")
        : MakeNotSupported("table_moved is not published yet");
}

}
