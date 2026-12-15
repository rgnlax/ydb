#include "schemeshard__table_events.h"
#include "schemeshard_cdc_stream_common.h"

#include <google/protobuf/util/message_differencer.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>

namespace NKikimr::NSchemeShard {

namespace {

void FillColumn(NKikimrSchemeObjectEvents::TColumn& item, const TTableInfo::TColumn& column) {
    item.SetName(column.Name);
    item.SetType(NScheme::TypeName(column.PType, column.PTypeMod));
    item.SetNotNull(column.NotNull);
    item.SetFamily(column.Family);
}

template <class TItems>
bool SameItems(const TItems& lhs, const TItems& rhs) {
    return lhs.size() == rhs.size() && std::equal(lhs.begin(), lhs.end(), rhs.begin(), [](const auto& first, const auto& second) {
        return first.SerializeAsString() == second.SerializeAsString();
    });
}

void KeepStorageChanges(const NKikimrSchemeOp::TStorageConfig& before, NKikimrSchemeOp::TFamilyDescription& family) {
    using google::protobuf::util::MessageDifferencer;
    auto& storage = *family.MutableStorageConfig();
    if (before.HasSysLog() && MessageDifferencer::Equals(before.GetSysLog(), storage.GetSysLog())) {
        storage.ClearSysLog();
    }
    if (before.HasLog() && MessageDifferencer::Equals(before.GetLog(), storage.GetLog())) {
        storage.ClearLog();
    }
    if (before.HasData() && MessageDifferencer::Equals(before.GetData(), storage.GetData())) {
        storage.ClearData();
    }
    if (before.HasExternal() && MessageDifferencer::Equals(before.GetExternal(), storage.GetExternal())) {
        storage.ClearExternal();
    }
    if (before.HasDataThreshold() && before.GetDataThreshold() == storage.GetDataThreshold()) {
        storage.ClearDataThreshold();
    }
    if (before.HasExternalThreshold() && before.GetExternalThreshold() == storage.GetExternalThreshold()) {
        storage.ClearExternalThreshold();
    }
    if (before.HasExternalChannelsCount() && before.GetExternalChannelsCount() == storage.GetExternalChannelsCount()) {
        storage.ClearExternalChannelsCount();
    }
    if (!storage.ByteSizeLong()) {
        family.ClearStorageConfig();
    }
}

NKikimrSchemeObjectEvents::TTableSettings ChangedSettings(const NKikimrSchemeOp::TTableDescription& previous,
        const NKikimrSchemeOp::TTableDescription& current)
{
    NKikimrSchemeObjectEvents::TTableSettings result;
    const auto& before = previous.GetPartitionConfig();
    const auto& after = current.GetPartitionConfig();
    if (before.GetPartitioningPolicy().SerializeAsString() != after.GetPartitioningPolicy().SerializeAsString()) {
        result.MutablePartitioningPolicy()->CopyFrom(after.GetPartitioningPolicy());
    }
    if (before.GetCompactionPolicy().SerializeAsString() != after.GetCompactionPolicy().SerializeAsString()) {
        result.MutableCompactionPolicy()->CopyFrom(after.GetCompactionPolicy());
    }
    if (before.GetEnableFilterByKey() != after.GetEnableFilterByKey()) {
        result.SetEnableFilterByKey(after.GetEnableFilterByKey());
    }
    THashMap<ui32, const NKikimrSchemeOp::TFamilyDescription*> oldFamilies;
    for (const auto& family : before.GetColumnFamilies()) {
        oldFamilies.emplace(family.GetId(), &family);
    }
    for (const auto& family : after.GetColumnFamilies()) {
        const auto* old = oldFamilies.Value(family.GetId(), nullptr);
        if (old && google::protobuf::util::MessageDifferencer::Equals(*old, family)) {
            continue;
        }
        auto& target = *result.AddColumnFamilies();
        target.CopyFrom(family);
        target.ClearRoom();
        target.ClearIsNamedTier();
        if (old && old->HasStorageConfig() && family.HasStorageConfig()) {
            KeepStorageChanges(old->GetStorageConfig(), target);
        }
    }
    if (!SameItems(before.GetFollowerGroups(), after.GetFollowerGroups())
        || before.GetFollowerCount() != after.GetFollowerCount()
        || before.GetCrossDataCenterFollowerCount() != after.GetCrossDataCenterFollowerCount())
    {
        if (after.FollowerGroupsSize()) {
            result.MutableFollowerGroups()->CopyFrom(after.GetFollowerGroups());
        } else if (after.HasCrossDataCenterFollowerCount()) {
            result.SetCrossDataCenterFollowerCount(after.GetCrossDataCenterFollowerCount());
        } else {
            result.SetFollowerCount(after.GetFollowerCount());
        }
    }
    if (previous.GetTTLSettings().SerializeAsString() != current.GetTTLSettings().SerializeAsString()) {
        if (current.GetTTLSettings().HasEnabled()) {
            result.MutableTTLSettings()->CopyFrom(current.GetTTLSettings());
        } else {
            result.MutableTTLSettings()->MutableDisabled();
        }
    }
    if (previous.GetDetailedMetricsSettings().SerializeAsString() != current.GetDetailedMetricsSettings().SerializeAsString()) {
        if (current.HasDetailedMetricsSettings()) {
            result.MutableDetailedMetricsSettings()->CopyFrom(current.GetDetailedMetricsSettings());
        } else {
            result.MutableDetailedMetricsSettings()->MutableNotConfigured();
        }
    }
    return result;
}

bool CanPublishIndex(TOperationContext& context, const TPath& table, const TPath& path) {
    if (!table.Base()->IsTable() || !IsUserTablePath(table) || table.IsUnderDeleting()
        || !context.SS->AreSchemeObjectEventsEnabledFor(table) || path.LeafName().StartsWith("__ydb_"))
    {
        return false;
    }
    const auto& info = context.SS->Tables.at(table.Base()->PathId);
    return !info->IsBackup && !info->IsRestore && !info->IsTemporary && !info->IsAsyncReplica()
        && context.SS->Indexes.at(path.Base()->PathId)->State == NKikimrSchemeOp::EIndexStateReady;
}

bool HasSequenceDefault(const TTableInfo& table, TStringBuf path = {}) {
    const auto matches = [path](const auto& entry) {
        const auto& column = entry.second;
        return !column.IsDropped() && column.DefaultKind == ETableColumnDefaultKind::FromSequence
            && column.DefaultValue.StartsWith('/') && (!path || CanonizePath(column.DefaultValue) == path);
    };
    return AnyOf(table.Columns, matches) || (table.AlterData && AnyOf(table.AlterData->Columns, matches));
}

}

bool HasReplicationStream(TOperationContext& context, const TPath& path, bool requireSchemaChanges) {
    for (const auto& [_, id] : path.Base()->GetChildren()) {
        const auto& child = context.SS->PathsById.at(id);
        if (!child->Dropped() && child->IsCdcStream() && child->AsyncReplication.IsDefined()
            && (!requireSchemaChanges || context.SS->CdcStreams.at(id)->SchemaChanges))
        {
            return true;
        }
    }
    return false;
}

void TSchemeShard::UpdateSequenceDefaults(const TPathId& tableId, const TTableInfo& table) {
    if (HasSequenceDefault(table)) {
        TablesWithSequenceDefaults.insert(tableId);
    } else {
        TablesWithSequenceDefaults.erase(tableId);
    }
}

bool IsReplicatedSequenceDefault(TOperationContext& context, const TPath& sequence, TPathId exceptTable) {
    const auto name = sequence.PathString();
    for (const auto& id : context.SS->TablesWithSequenceDefaults) {
        const auto* table = context.SS->Tables.FindPtr(id);
        if (id == exceptTable || !table || !HasSequenceDefault(**table, name)) {
            continue;
        }
        const auto path = TPath::Init(id, context.SS);
        if (!path.IsResolved() || path.IsDeleted() || (id == sequence->ParentPathId && path.IsUnderOperation())) {
            continue;
        }
        if ((*table)->IsAsyncReplica() || HasReplicationStream(context, path)) {
            return true;
        }
    }
    return false;
}

bool ResolveColumnConstraintTopic(TSchemeShard& ss, const TPath& path, NSchemeObjectEvents::TEventTopicIdentity& topic) {
    topic = {};
    bool needsBarrier = false;
    bool allSupportBarrier = true;
    for (const auto& [_, childId] : path.Base()->GetChildren()) {
        const auto& child = ss.PathsById.at(childId);
        if (!child->IsCdcStream() || child->Dropped() || !child->AsyncReplication.IsDefined()) {
            continue;
        }
        const bool schemaChanges = ss.CdcStreams.at(childId)->SchemaChanges;
        needsBarrier |= schemaChanges;
        allSupportBarrier &= schemaChanges && SupportsColumnConstraints(*child);
    }
    if (!needsBarrier) {
        return true;
    }
    if (!allSupportBarrier || !IsUserTablePath(path) || !AppData()->FeatureFlags.GetEnableAsyncReplicationColumnConstraints()) {
        return false;
    }
    topic = ss.GetSchemeObjectEventTopic(path);
    return bool(topic);
}

NKikimrSchemeObjectEvents::TColumnConstraintsChanged ColumnConstraintsChange(
    TOperationContext& context, const TTxState& txState, bool finishingBuild)
{
    NKikimrSchemeObjectEvents::TColumnConstraintsChanged change;
    const auto tableId = txState.TargetPathId;
    const auto path = TPath::Init(tableId, context.SS);
    const auto& table = *context.SS->Tables.at(tableId);
    if (table.IsAsyncReplica() || table.IsBackup || table.IsRestore || table.IsTemporary || !IsUserTablePath(path)
        || !HasReplicationStream(context, path, true))
    {
        return change;
    }

    const auto& columns = finishingBuild ? table.Columns : table.AlterData->Columns;
    for (const auto& [id, column] : columns) {
        if (!finishingBuild && txState.SchemeObjectEventTopic && DropsSequenceColumn(column, table.AlterData->AlterVersion)) {
            auto& changed = *change.AddColumns();
            changed.SetName(column.Name);
            changed.SetType(NScheme::TypeName(column.PType, column.PTypeMod));
            changed.SetDropSequenceColumn(true);
            continue;
        }
        if (column.IsDropped() || column.IsBuildInProgress != finishingBuild || column.Name.StartsWith("__ydb_")) {
            continue;
        }
        const auto* old = finishingBuild ? nullptr : table.Columns.FindPtr(id);
        const bool changedNotNull = old ? old->NotNull != column.NotNull : column.NotNull;
        const bool changedDefault = old ? old->DefaultKind != column.DefaultKind || old->DefaultValue != column.DefaultValue
            : column.DefaultKind != ETableColumnDefaultKind::None;
        if (!changedNotNull && !changedDefault) {
            continue;
        }
        auto& changed = *change.AddColumns();
        changed.SetName(column.Name);
        changed.SetType(NScheme::TypeName(column.PType, column.PTypeMod));
        if (changedNotNull) {
            changed.SetNotNull(column.NotNull);
            if (old && column.NotNull) {
                change.SetValidateNotNull(true);
            }
        }
        if (changedDefault) {
            switch (column.DefaultKind) {
            case ETableColumnDefaultKind::FromLiteral:
                Y_ENSURE(changed.MutableDefaultFromLiteral()->ParseFromString(column.DefaultValue));
                break;
            case ETableColumnDefaultKind::FromSequence: {
                changed.SetDefaultFromSequence(column.DefaultValue);
                if (column.DefaultValue.StartsWith('/')) {
                    const auto sequence = TPath::Resolve(column.DefaultValue, context.SS);
                    if (sequence.IsResolved() && !sequence.IsDeleted() && sequence->IsSequence()) {
                        sequence.Base()->PathId.ToProto(changed.MutableSequencePathId());
                    }
                }
                break;
            }
            case ETableColumnDefaultKind::None:
                changed.SetDropDefault(true);
                break;
            case ETableColumnDefaultKind::FromExpression:
                return {};
            }
        }
    }
    if (finishingBuild && change.ColumnsSize()) {
        change.SetBackfill(true);
    }
    return change;
}

void PublishColumnConstraintsChange(TOperationContext& context, NIceDb::TNiceDb& db, const TTxState& txState,
    TStepId step, TTxId txId, bool finishingBuild)
{
    auto change = ColumnConstraintsChange(context, txState, finishingBuild);
    if (change.ColumnsSize()) {
        change.SetBarrierTxId(ui64(txId));
        EnqueueSchemeObjectEvent(context, db, TPath::Init(txState.TargetPathId, context.SS), ui64(step), std::move(change),
            txState.SchemeObjectEventTopic);
    }
}

void PublishIndexCreated(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, TStepId step, TTxId txId,
        const TString& replacedIndex)
{
    const auto table = path.Parent();
    if (table.Base()->CreateTxId == txId || !CanPublishIndex(context, table, path)) {
        return;
    }
    const auto& index = *context.SS->Indexes.at(path.Base()->PathId);
    NKikimrSchemeObjectEvents::TIndexCreated change;
    if (replacedIndex) {
        change.SetReplacedIndex(replacedIndex);
    }
    auto& definition = *change.MutableDefinition();
    definition.SetName(path.LeafName());
    definition.SetType(index.Type);
    definition.MutableKeyColumnNames()->Assign(index.IndexKeys.begin(), index.IndexKeys.end());
    definition.MutableDataColumnNames()->Assign(index.IndexDataColumns.begin(), index.IndexDataColumns.end());
    const auto& description = index.SpecializedIndexDescription;
    if (const auto* bloom = std::get_if<NKikimrSchemeOp::TBloomFilter>(&description)) {
        *definition.MutableBloomFilterDescription() = *bloom;
    } else if (const auto* tree = std::get_if<NKikimrSchemeOp::TVectorIndexKmeansTreeDescription>(&description)) {
        *definition.MutableVectorIndexKmeansTreeDescription() = *tree;
    } else if (const auto* hnsw = std::get_if<NKikimrSchemeOp::THnswIndexDescription>(&description)) {
        *definition.MutableHnswIndexDescription()->MutableSettings() = hnsw->GetSettings();
    } else if (const auto* fulltext = std::get_if<NKikimrSchemeOp::TFulltextIndexDescription>(&description)) {
        *definition.MutableFulltextIndexDescription() = *fulltext;
    }
    if (!TTableIndexInfo::IsLocalIndex(index.Type) && HasReplicationStream(context, table)) {
        change.SetBarrierTxId(ui64(txId));
    }
    PublishSchemeObjectEvent(context, db, table, ui64(step), std::move(change), path.Base()->PathId);
}

void PublishIndexDropped(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, TStepId step, TTxId txId) {
    const auto table = path.Parent();
    if (!CanPublishIndex(context, table, path)) {
        return;
    }
    const auto& index = *context.SS->Indexes.at(path.Base()->PathId);
    const auto* main = context.SS->FindTx(TOperationId(txId, 0));
    if (main && main->TxType == TTxState::TxUpdateMainTableOnIndexMove
        && NCdcStreamAtTable::SupportsIndexReplacement(*context.SS, path))
    {
        return;
    }
    NKikimrSchemeObjectEvents::TIndexDropped change;
    change.SetName(path.LeafName());
    change.SetType(index.Type);
    if (!TTableIndexInfo::IsLocalIndex(index.Type) && HasReplicationStream(context, table)) {
        change.SetBarrierTxId(ui64(txId));
    }
    PublishSchemeObjectEvent(context, db, table, ui64(step), std::move(change), path.Base()->PathId);
}

void PublishIndexRenamed(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& from, const TPath& to, TStepId step) {
    const auto table = from.Parent();
    if (table.Base()->PathId != to.Parent().Base()->PathId) {
        return;
    }
    if (NCdcStreamAtTable::SupportsIndexReplacement(*context.SS, from)) {
        NCdcStreamAtTable::RecordIndexRetirement(context, db, to, step);
        return PublishIndexCreated(context, db, to, step, to->CreateTxId,
            from.LeafName().StartsWith("__ydb_rebuild_") ? to.LeafName() : from.LeafName());
    }
    if (!CanPublishIndex(context, table, from)) {
        return;
    }
    NKikimrSchemeObjectEvents::TIndexRenamed change;
    change.SetName(from.LeafName());
    change.SetNewName(to.LeafName());
    change.SetType(context.SS->Indexes.at(from.Base()->PathId)->Type);
    PublishSchemeObjectEvent(context, db, table, ui64(step), std::move(change), to.Base()->PathId);
}

void PublishPrimaryKeyExtended(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path,
        const TTableInfo& table, TStepId step, TTxId txId, const NSchemeObjectEvents::TEventTopicIdentity& topic)
{
    const auto& keys = table.AlterData->KeyColumnIds;
    if (keys.size() <= table.KeyColumnIds.size() || (!topic && !HasReplicationStream(context, path))) {
        return;
    }

    NKikimrSchemeObjectEvents::TPrimaryKeyExtended change;
    change.SetBarrierTxId(ui64(txId));
    change.SetPreviousPrimaryKeySize(table.KeyColumnIds.size());
    for (const auto id : keys) {
        const auto* old = table.Columns.FindPtr(id);
        change.AddKeyColumnNames(old ? old->Name : table.AlterData->Columns.at(id).Name);
    }
    EnqueueSchemeObjectEvent(context, db, path, ui64(step), std::move(change), topic);
}

void PublishTableCreated(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, const TTableInfo& table,
        const NSchemeObjectEvents::TEventTopicIdentity& acceptedTopic)
{
    if (!acceptedTopic && (table.IsBackup || table.IsRestore || table.IsTemporary || table.IsAsyncReplica() || !IsUserTablePath(path)))
    {
        return;
    }
    const auto topic = acceptedTopic ? acceptedTopic : context.SS->GetSchemeObjectEventTopic(path);
    if (!topic) {
        return;
    }
    NKikimrSchemeObjectEvents::TTableCreated change;
    for (const auto& [_, column] : table.Columns) {
        if (!column.IsDropped()) {
            FillColumn(*change.AddColumns(), column);
        }
    }
    for (const auto id : table.KeyColumnIds) {
        change.AddKeys(table.Columns.at(id).Name);
    }
    *change.MutableSettings() = ChangedSettings({}, table.TableDescription);
    EnqueueSchemeObjectEvent(context, db, path, table.AlterVersion, std::move(change), topic);
}

void PublishTableAltered(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, const TTableInfo& table,
        const NKikimrSchemeOp::TTableDescription& previous, NKikimrSchemeObjectEvents::TTableAltered change)
{
    const auto& current = table.TableDescription;
    auto settings = ChangedSettings(previous, current);
    if (settings.ByteSizeLong()) {
        *change.MutableSettings() = std::move(settings);
    }
    if (HasReplicationStream(context, path)) {
        change.ClearChangedFamilies();
    } else {
        for (const auto& [_, column] : table.Columns) {
            if (column.DeleteVersion == table.AlterVersion) {
                change.AddDropped(column.Name);
            } else if (column.CreateVersion == table.AlterVersion) {
                FillColumn(*change.AddAdded(), column);
            }
        }
    }
    if (change.ByteSizeLong()) {
        PublishSchemeObjectEvent(context, db, path, table.AlterVersion, std::move(change));
    }
    for (const auto& item : current.GetMultiColumnStatistics()) {
        if (!AnyOf(previous.GetMultiColumnStatistics(), [&](const auto& old) { return item.GetName() == old.GetName(); })) {
            NKikimrSchemeObjectEvents::TStatisticsCreated added;
            added.MutableStatistics()->CopyFrom(item);
            added.MutableStatistics()->ClearColumnIds();
            PublishSchemeObjectEvent(context, db, path, table.AlterVersion, std::move(added));
        }
    }
    for (const auto& item : previous.GetMultiColumnStatistics()) {
        if (!AnyOf(current.GetMultiColumnStatistics(), [&](const auto& now) { return item.GetName() == now.GetName(); })) {
            NKikimrSchemeObjectEvents::TStatisticsDropped removed;
            removed.SetName(item.GetName());
            PublishSchemeObjectEvent(context, db, path, table.AlterVersion, std::move(removed));
        }
    }
}

}
