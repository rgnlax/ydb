#include "table.h"

#include <ydb/core/base/table_index.h>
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

constexpr TStringBuf RebuiltIndexPrefix = "__ydb_rebuild_";

bool IsMainTable(const TTxEvent& txEvent, const TTxEventObject& object) {
    return object.GetPathType() == NKikimrSchemeOp::EPathTypeTable
        && object.GetParentPathType() != NKikimrSchemeOp::EPathTypeTableIndex
        && !object.GetIsServiceTable()
        && !IsTemporaryPath(txEvent, object.GetPath());
}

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

NKikimrSchemeOp::TTableDescription MakeIndexImplTableDescription(const NKikimrSchemeOp::TTableDescription& source) {
    auto description = source;
    for (auto& family : *description.MutablePartitionConfig()->MutableColumnFamilies()) {
        family.ClearRoom();
        family.ClearIsNamedTier();
    }
    return description;
}

TError MakeNoDescriptionError(const TTxEvent& txEvent, const TTxEventObject& table) {
    return {
        Ydb::StatusIds::INTERNAL_ERROR,
        TStringBuilder() << "Tx event " << txEvent.GetSeqNo() << " does not describe table " << table.GetPath(),
    };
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
    TEvent event;
    event.SetEventType(NKikimrReplicationSchemeEvents::TABLE_CREATED);
    *event.MutableEntity() = MakeEntityRef(object, NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);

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
    TEvent event;
    event.SetEventType(NKikimrReplicationSchemeEvents::TABLE_DROPPED);
    *event.MutableEntity() = MakeEntityRef(object, NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);
    event.MutableTableDropped()->SetName(GetObjectName(object));
    return event;
}

TTxEventObject MakeIndexObject(
    const TTxEvent& txEvent,
    const TTxEventObject& table,
    const NKikimrSchemeOp::TIndexDescription& index)
{
    for (const auto& object : txEvent.GetObjects()) {
        if (object.GetPathId().GetOwnerId() == index.GetPathOwnerId()
            && object.GetPathId().GetLocalId() == index.GetLocalPathId())
        {
            return object;
        }
    }

    TTxEventObject object;
    object.MutablePathId()->SetOwnerId(index.GetPathOwnerId());
    object.MutablePathId()->SetLocalId(index.GetLocalPathId());
    object.SetPath(TStringBuilder() << table.GetPath() << "/" << index.GetName());
    object.SetPathType(NKikimrSchemeOp::EPathTypeTableIndex);
    return object;
}

NKikimrReplicationSchemeEvents::TIndexDefinition MakeIndexDefinition(const NKikimrSchemeOp::TIndexDescription& index) {
    NKikimrReplicationSchemeEvents::TIndexDefinition definition;
    *definition.MutableKeyColumnNames() = index.GetKeyColumnNames();
    *definition.MutableDataColumnNames() = index.GetDataColumnNames();
    for (const auto& description : index.GetIndexImplTableDescriptions()) {
        *definition.AddIndexImplTableDescriptions() = MakeIndexImplTableDescription(description);
    }
    definition.SetState(index.GetState());

    switch (index.GetSpecializedIndexDescriptionCase()) {
        case NKikimrSchemeOp::TIndexDescription::kVectorIndexKmeansTreeDescription:
            *definition.MutableVectorIndexKmeansTreeDescription() = index.GetVectorIndexKmeansTreeDescription();
            break;
        case NKikimrSchemeOp::TIndexDescription::kFulltextIndexDescription:
            *definition.MutableFulltextIndexDescription() = index.GetFulltextIndexDescription();
            break;
        case NKikimrSchemeOp::TIndexDescription::kBloomFilterDescription:
            *definition.MutableBloomFilterDescription() = index.GetBloomFilterDescription();
            break;
        case NKikimrSchemeOp::TIndexDescription::kBloomNGrammFilterDescription:
            *definition.MutableBloomNGrammFilterDescription() = index.GetBloomNGrammFilterDescription();
            break;
        case NKikimrSchemeOp::TIndexDescription::kHnswIndexDescription:
            *definition.MutableHnswIndexDescription() = index.GetHnswIndexDescription();
            break;
        case NKikimrSchemeOp::TIndexDescription::SPECIALIZEDINDEXDESCRIPTION_NOT_SET:
            break;
    }
    return definition;
}

TEvent MakeIndexCreated(
    const TTxEvent& txEvent,
    const TTxEventObject& table,
    const NKikimrSchemeOp::TIndexDescription& index)
{
    TEvent event;
    event.SetEventType(NKikimrReplicationSchemeEvents::INDEX_CREATED);
    *event.MutableEntity() = MakeEntityRef(
        MakeIndexObject(txEvent, table, index), NKikimrReplicationSchemeEvents::ENTITY_TYPE_INDEX);

    auto& created = *event.MutableIndexCreated();
    created.SetName(index.GetName());
    *created.MutableTable() = MakeEntityRef(table, NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);
    created.SetIndexType(index.GetType());
    *created.MutableDefinition() = MakeIndexDefinition(index);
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

THandleResult HandleApplyIndexBuild(const TTxEvent& txEvent) {
    const TString& indexName = txEvent.GetModifyScheme().GetApplyIndexBuild().GetIndexName();
    if (indexName.empty()) {
        return MakeNotSupported("column_constraints_changed is not published yet for a new column with a default");
    }
    if (indexName.StartsWith(RebuiltIndexPrefix) || indexName == NTableIndex::NFulltext::RowIdUniqueIndexName) {
        return THandledTxEvent{};
    }

    for (const auto& object : txEvent.GetObjects()) {
        if (!IsMainTable(txEvent, object)) {
            continue;
        }
        if (!object.GetDescription().HasTable()) {
            return MakeNoDescriptionError(txEvent, object);
        }
        const auto& indexes = object.GetDescription().GetTable().GetTableIndexes();
        const auto index = FindIf(indexes, [&](const auto& description) {
            return description.GetName() == indexName;
        });
        if (index == indexes.end()) {
            return TError{
                Ydb::StatusIds::INTERNAL_ERROR,
                TStringBuilder() << "Tx event " << txEvent.GetSeqNo() << " does not describe index " << indexName
                                 << " of table " << object.GetPath(),
            };
        }
        return THandledTxEvent{.Events = {MakeIndexCreated(txEvent, object, *index)}};
    }
    return THandledTxEvent{};
}

}
