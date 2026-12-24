#include "column_constraints.h"
#include "index.h"

#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/follower_group.pb.h>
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

bool IsRebuiltIndex(const TString& name) {
    return name.StartsWith(RebuiltIndexPrefix);
}

NKikimrSchemeOp::TTableDescription MakeIndexImplTableDescription(const NKikimrSchemeOp::TTableDescription& source) {
    auto description = source;
    for (auto& family : *description.MutablePartitionConfig()->MutableColumnFamilies()) {
        family.ClearRoom();
        family.ClearIsNamedTier();
    }
    return description;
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

TEvent MakeIndexRenamed(const TTxEvent& txEvent, const TTxEventObject& index) {
    auto event = MakeEvent(
        index, NKikimrReplicationSchemeEvents::INDEX_RENAMED, NKikimrReplicationSchemeEvents::ENTITY_TYPE_INDEX);
    auto& renamed = *event.MutableIndexRenamed();
    renamed.SetName(TString(TStringBuf(index.GetSourcePath()).RAfter('/')));
    renamed.SetNewName(GetObjectName(index));
    *renamed.MutableTable() = MakeTableRefOf(txEvent, index);
    if (index.HasIndexType()) {
        renamed.SetIndexType(index.GetIndexType());
    }
    return event;
}

THandleResult MakeDescribedIndexCreated(const TTxEvent& txEvent, const TTxEventObject& table, const TString& indexName) {
    if (!table.GetDescription().HasTable()) {
        return MakeNoDescriptionError(txEvent, table);
    }
    const auto* index = FindIfPtr(table.GetDescription().GetTable().GetTableIndexes(), [&](const auto& description) {
        return description.GetName() == indexName;
    });
    if (!index) {
        return TError{
            Ydb::StatusIds::INTERNAL_ERROR,
            TStringBuilder() << "Tx event " << txEvent.GetSeqNo() << " does not describe index " << indexName
                             << " of table " << table.GetPath(),
        };
    }
    return THandledTxEvent{.Events = {MakeIndexCreated(txEvent, table, *index)}};
}

}

bool IsServiceIndex(const TString& name) {
    return IsRebuiltIndex(name) || name == NTableIndex::NFulltext::RowIdUniqueIndexName;
}

TEvent MakeIndexDropped(const TTxEvent& txEvent, const TTxEventObject& index) {
    auto event = MakeEvent(
        index, NKikimrReplicationSchemeEvents::INDEX_DROPPED, NKikimrReplicationSchemeEvents::ENTITY_TYPE_INDEX);
    auto& dropped = *event.MutableIndexDropped();
    dropped.SetName(GetObjectName(index));
    *dropped.MutableTable() = MakeTableRefOf(txEvent, index);
    if (index.HasIndexType()) {
        dropped.SetIndexType(index.GetIndexType());
    }
    return event;
}

TEvent MakeIndexCreated(
    const TTxEvent& txEvent,
    const TTxEventObject& table,
    const NKikimrSchemeOp::TIndexDescription& index)
{
    auto event = MakeEvent(
        MakeIndexObject(txEvent, table, index),
        NKikimrReplicationSchemeEvents::INDEX_CREATED,
        NKikimrReplicationSchemeEvents::ENTITY_TYPE_INDEX);

    auto& created = *event.MutableIndexCreated();
    created.SetName(index.GetName());
    *created.MutableTable() = MakeEntityRef(table, NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);
    created.SetIndexType(index.GetType());
    *created.MutableDefinition() = MakeIndexDefinition(index);
    return event;
}

THandleResult HandleApplyIndexBuild(const TTxEvent& txEvent) {
    const TString& indexName = txEvent.GetModifyScheme().GetApplyIndexBuild().GetIndexName();
    if (indexName.empty()) {
        return HandleApplyColumnBuild(txEvent);
    }
    const auto* table = FindMainTable(txEvent);
    if (IsServiceIndex(indexName) || !table) {
        return THandledTxEvent{};
    }
    return MakeDescribedIndexCreated(txEvent, *table, indexName);
}

THandleResult HandleMoveIndex(const TTxEvent& txEvent) {
    if (FindObject(txEvent, NKikimrSchemeOp::EPathTypeColumnTable)) {
        return THandledTxEvent{.NotSupportedChanges = {"index_renamed is not published yet for column tables"}};
    }
    const auto* table = FindMainTable(txEvent);
    const auto* moved = FindIfPtr(txEvent.GetObjects(), [](const auto& object) {
        return HasTxType(object, NSchemeShard::TxMoveTableIndex);
    });
    if (!table || !moved) {
        return MakeNoObjectError(txEvent, "moved index");
    }

    THandledTxEvent handled;
    for (const auto& object : txEvent.GetObjects()) {
        if (HasTxType(object, NSchemeShard::TxDropTableIndex)) {
            handled.Events.push_back(MakeIndexDropped(txEvent, object));
        }
    }
    if (!IsRebuiltIndex(TString(TStringBuf(moved->GetSourcePath()).RAfter('/')))) {
        handled.Events.push_back(MakeIndexRenamed(txEvent, *moved));
        return handled;
    }

    auto created = MakeDescribedIndexCreated(txEvent, *table, GetObjectName(*moved));
    if (std::holds_alternative<TError>(created)) {
        return created;
    }
    handled.Events.push_back(std::move(std::get<THandledTxEvent>(created).Events[0]));
    return handled;
}

THandleResult HandleAlterIndexTable(const TTxEvent& txEvent) {
    const auto* index = FindObject(txEvent, NKikimrSchemeOp::EPathTypeTableIndex);
    if (!index) {
        return THandledTxEvent{.NotSupportedChanges = {"the altered object is neither a row table nor an index"}};
    }

    NKikimrReplicationSchemeEvents::TIndexChanges changes;
    const auto& config = txEvent.GetModifyScheme().GetAlterTable().GetPartitionConfig();
    if (config.HasPartitioningPolicy()) {
        *changes.MutablePartitioningPolicy() = config.GetPartitioningPolicy();
    }
    *changes.MutableFollowerGroups() = config.GetFollowerGroups();
    if (config.HasFollowerCount()) {
        changes.SetFollowerCount(config.GetFollowerCount());
    }
    if (config.HasCrossDataCenterFollowerCount()) {
        changes.SetCrossDataCenterFollowerCount(config.GetCrossDataCenterFollowerCount());
    }
    if (changes.ByteSizeLong() == 0) {
        return THandledTxEvent{.NotSupportedChanges = {"index_altered does not carry this setting yet"}};
    }

    auto event = MakeEvent(
        *index, NKikimrReplicationSchemeEvents::INDEX_ALTERED, NKikimrReplicationSchemeEvents::ENTITY_TYPE_INDEX);
    auto& altered = *event.MutableIndexAltered();
    altered.SetName(GetObjectName(*index));
    *altered.MutableTable() = MakeTableRefOf(txEvent, *index);
    if (index->HasIndexType()) {
        altered.SetIndexType(index->GetIndexType());
    }
    altered.MutableChanges()->Swap(&changes);
    return THandledTxEvent{.Events = {std::move(event)}};
}

THandleResult HandleDropIndex(const TTxEvent& txEvent) {
    THandledTxEvent handled;
    for (const auto& object : txEvent.GetObjects()) {
        if (HasTxType(object, NSchemeShard::TxDropTableIndex) && !IsServiceIndex(GetObjectName(object))) {
            handled.Events.push_back(MakeIndexDropped(txEvent, object));
        }
    }
    return handled;
}

}
