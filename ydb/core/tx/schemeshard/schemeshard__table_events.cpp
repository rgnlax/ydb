#include "schemeshard__table_events.h"

#include <util/generic/algorithm.h>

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
    if (!SameItems(before.GetColumnFamilies(), after.GetColumnFamilies())) {
        for (const auto& family : after.GetColumnFamilies()) {
            auto& target = *result.AddColumnFamilies();
            target.CopyFrom(family);
            target.ClearRoom();
            target.ClearIsNamedTier();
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

bool HasReplicationStream(TOperationContext& context, const TPath& path) {
    for (const auto& [_, id] : path.Base()->GetChildren()) {
        const auto& child = context.SS->PathsById.at(id);
        if (!child->Dropped() && child->IsCdcStream() && child->AsyncReplication.IsDefined()) {
            return true;
        }
    }
    return false;
}

}

void PublishTableCreated(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, const TTableInfo& table) {
    if (table.IsBackup || table.IsRestore || table.IsTemporary || table.IsAsyncReplica()
        || !path.Parent().Base()->IsLikeDirectory() || !context.SS->AreSchemeObjectEventsEnabledFor(path))
    {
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
    PublishSchemeObjectEvent(context, db, path, table.AlterVersion, std::move(change));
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
