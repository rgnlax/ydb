#include "table_settings.h"

#include <ydb/core/protos/compaction.pb.h>
#include <ydb/core/protos/follower_group.pb.h>
#include <ydb/core/protos/table_metrics_settings.pb.h>

namespace NKikimr::NReplication::NSchemeEvents {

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

}
