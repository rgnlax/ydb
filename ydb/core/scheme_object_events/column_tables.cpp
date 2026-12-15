#include "column_tables.h"

#include <util/generic/algorithm.h>

namespace NKikimr::NSchemeObjectEvents {

namespace {

void PrepareSchema(NKikimrSchemeOp::TColumnTableSchema& schema) {
    schema.ClearNextColumnId();
    schema.ClearNextColumnFamilyId();
    schema.ClearVersion();
    auto& columns = *schema.MutableColumns();
    SortBy(columns, [](const auto& column) { return column.GetId(); });
    for (auto& column : columns) {
        column.ClearId();
        column.ClearTypeId();
        column.ClearColumnFamilyId();
        column.ClearCreatedDefaultValue();
    }
    for (auto& index : *schema.MutableIndexes()) {
        index.ClearId();
    }
}

}

NKikimrSchemeObjectEvents::TColumnStoreCreated MakeColumnStoreCreated(
        const NKikimrSchemeOp::TColumnStoreDescription& store, const NKikimrSchemeOp::TColumnStorageConfig& storage)
{
    NKikimrSchemeObjectEvents::TColumnStoreCreated change;
    change.SetColumnShardCount(store.GetColumnShardCount());
    *change.MutableStorageConfig() = storage;
    for (const auto& source : store.GetSchemaPresets()) {
        auto& preset = *change.AddSchemaPresets();
        preset.SetName(source.GetName());
        *preset.MutableSchema() = source.GetSchema();
        PrepareSchema(*preset.MutableSchema());
    }
    return change;
}

NKikimrSchemeObjectEvents::TColumnTableCreated MakeColumnTableCreated(const NKikimrSchemeOp::TColumnTableDescription& table) {
    NKikimrSchemeObjectEvents::TColumnTableCreated change;
    if (table.HasSchema()) {
        *change.MutableSchema() = table.GetSchema();
        PrepareSchema(*change.MutableSchema());
    } else {
        change.SetSchemaPresetName(table.GetSchemaPresetName());
        change.SetSourceStoreId(table.GetColumnStorePathId().GetLocalId());
    }
    change.SetColumnShardCount(table.GetColumnShardCount());
    if (table.HasStorageConfig()) {
        *change.MutableStorageConfig() = table.GetStorageConfig();
    }
    if (table.HasSharding()) {
        auto& sharding = *change.MutableSharding();
        if (table.GetSharding().HasHashSharding()) {
            auto& hash = *sharding.MutableHashSharding();
            hash = table.GetSharding().GetHashSharding();
            hash.ClearTabletsForConsistency();
            hash.ClearTabletsForModulo();
        } else if (table.GetSharding().HasRandomSharding()) {
            sharding.MutableRandomSharding();
        }
    }
    if (table.HasTtlSettings()) {
        *change.MutableTtlSettings() = table.GetTtlSettings();
        change.MutableTtlSettings()->ClearVersion();
    }
    for (const auto& source : table.GetMultiColumnStatistics()) {
        auto& statistics = *change.AddStatistics();
        statistics = source;
        statistics.ClearColumnIds();
    }
    return change;
}

NKikimrSchemeObjectEvents::TColumnTableAltered MakeColumnTableAltered(const NKikimrSchemeOp::TAlterColumnTable& alter) {
    NKikimrSchemeObjectEvents::TColumnTableAltered change;
    if (alter.HasAlterSchema()) {
        *change.MutableAlterSchema() = alter.GetAlterSchema();
    }
    if (alter.HasAlterTtlSettings()) {
        *change.MutableAlterTtlSettings() = alter.GetAlterTtlSettings();
        change.MutableAlterTtlSettings()->ClearVersion();
    }
    for (const auto& source : alter.GetUpsertMultiColumnStatistics()) {
        auto& statistics = *change.AddUpsertStatistics();
        statistics = source;
        statistics.ClearColumnIds();
    }
    change.MutableDropStatistics()->CopyFrom(alter.GetDropMultiColumnStatistics());
    return change;
}

}
