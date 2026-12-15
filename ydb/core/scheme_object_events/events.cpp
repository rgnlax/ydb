#include "events.h"

#include <util/string/builder.h>

namespace NKikimr::NSchemeObjectEvents {

TString MakeEventsTopicPath(const TString& database) {
    return TStringBuilder() << database << "/.metadata/scheme_object_events";
}

bool IsPortableBlockStoreConfig(const NKikimrBlockStore::TVolumeConfig& config) {
    if (config.GetTabletVersion() == 3 && (config.PartitionsSize() != 1
        || config.GetPartitions(0).GetType() != NKikimrBlockStore::Default))
    {
        return false;
    }
    return !config.HasOpaque() && !config.HasEncryptionDesc() && !config.HasBaseDiskTabletId()
        && !config.HasBaseDiskId() && !config.HasBaseDiskCheckpointId() && config.GetStoragePoolName().empty()
        && !config.GetChannelProfileId() && !config.AgentIdsSize() && !config.HasPlacementGroupId()
        && !config.HasPlacementPartitionId() && !config.HasPlacementPartitionIndex() && config.GetTabletVersion() <= 3;
}

std::optional<NKikimrBlockStore::TVolumeConfig> MakePortableBlockStoreConfig(NKikimrBlockStore::TVolumeConfig config) {
    if (config.GetTabletVersion() != 3 && !config.GetStoragePoolName().empty()) {
        return std::nullopt;
    }
    config.ClearStoragePoolName();
    if (config.GetBaseDiskId().empty() && config.GetBaseDiskCheckpointId().empty() && !config.GetBaseDiskTabletId()) {
        config.ClearBaseDiskId();
        config.ClearBaseDiskCheckpointId();
        config.ClearBaseDiskTabletId();
    }
    if (config.GetPlacementGroupId().empty() && !config.GetPlacementPartitionIndex()) {
        config.ClearPlacementGroupId();
        config.ClearPlacementPartitionIndex();
    }
    if (!IsPortableBlockStoreConfig(config)) {
        return std::nullopt;
    }
    config.ClearVersion();
    config.ClearChannelProfileId();
    config.DiscardUnknownFields();
    return config;
}

void FillEntity(NKikimrSchemeObjectEvents::TEntity& entity, const TPathKey& key) {
    auto& path = *entity.MutablePath();
    key.PathId.ToProto(path.MutablePathId());
    path.SetPath(key.Path);
    if (key.PathType) {
        path.SetPathType(*key.PathType);
    }
    if (key.CreateTxId) {
        path.SetCreateTxId(key.CreateTxId);
    }
}

std::optional<EVersionAxis> GetVersionAxis(const NKikimrSchemeObjectEvents::TEvent& event) {
    switch (event.GetChangeCase()) {
    case NKikimrSchemeObjectEvents::TEvent::kGrantsAltered:
    case NKikimrSchemeObjectEvents::TEvent::kDatabaseGrantsAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TGrantsAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kOwnerAltered:
    case NKikimrSchemeObjectEvents::TEvent::kDatabaseOwnerAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TOwnerAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kUserAttributesAltered:
    case NKikimrSchemeObjectEvents::TEvent::kDatabaseUserAttributesAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TUserAttributesAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kDirectoryCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TDirectoryCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kDirectoryDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TDirectoryDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kUserCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TUserCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kUserAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TUserAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kUserDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TUserDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kGroupCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TGroupCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kGroupAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TGroupAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kGroupDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TGroupDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kViewCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TViewCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kViewDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TViewDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kSequenceCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TSequenceCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kSequenceAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TSequenceAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kSequenceDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TSequenceDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kCoordinationNodeCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TCoordinationNodeCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kCoordinationNodeAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TCoordinationNodeAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kCoordinationNodeDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TCoordinationNodeDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kResourcePoolCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TResourcePoolCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kResourcePoolAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TResourcePoolAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kResourcePoolDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TResourcePoolDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kSysViewCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TSysViewCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kSysViewDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TSysViewDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kBackupCollectionCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TBackupCollectionCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kBackupCollectionDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TBackupCollectionDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kExternalDataSourceCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TExternalDataSourceCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kExternalDataSourceAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TExternalDataSourceAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kExternalDataSourceDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TExternalDataSourceDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kExternalTableCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TExternalTableCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kExternalTableAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TExternalTableAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kExternalTableDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TExternalTableDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kColumnStoreCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TColumnStoreCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kColumnStoreAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TColumnStoreAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kColumnStoreDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TColumnStoreDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kColumnTableCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TColumnTableCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kColumnTableAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TColumnTableAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kColumnTableDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TColumnTableDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kTableCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TTableCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kTableAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TTableAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kTableTruncated:
        return TEventTraits<NKikimrSchemeObjectEvents::TTableTruncated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kTableDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TTableDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kPrimaryKeyExtended:
        return TEventTraits<NKikimrSchemeObjectEvents::TPrimaryKeyExtended>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kStatisticsCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TStatisticsCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kStatisticsDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TStatisticsDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kChangefeedCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TChangefeedCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kChangefeedAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TChangefeedAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kChangefeedDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TChangefeedDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kTopicCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TTopicCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kTopicAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TTopicAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kTopicDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TTopicDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kSecretCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TSecretCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kSecretAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TSecretAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kSecretDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TSecretDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kStreamingQueryCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TStreamingQueryCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kStreamingQueryAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TStreamingQueryAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kStreamingQueryDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TStreamingQueryDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kGroupRenamed:
        return TEventTraits<NKikimrSchemeObjectEvents::TGroupRenamed>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kColumnConstraintsChanged:
        return TEventTraits<NKikimrSchemeObjectEvents::TColumnConstraintsChanged>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kIndexCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TIndexCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kIndexDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TIndexDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kIndexRenamed:
        return TEventTraits<NKikimrSchemeObjectEvents::TIndexRenamed>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kIndexAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TIndexAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kDatabaseAltered:
    case NKikimrSchemeObjectEvents::TEvent::kDatabaseSettingsChanged:
        return TEventTraits<NKikimrSchemeObjectEvents::TDatabaseAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kDatabaseCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TDatabaseCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kDatabaseDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TDatabaseDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kTransferCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TTransferCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kTransferAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TTransferAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kTransferDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TTransferDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kAsyncReplicationCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TAsyncReplicationCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kAsyncReplicationAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TAsyncReplicationAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kAsyncReplicationDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TAsyncReplicationDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kResourcePoolClassifierCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TResourcePoolClassifierCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kResourcePoolClassifierAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TResourcePoolClassifierAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kResourcePoolClassifierDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TResourcePoolClassifierDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kRateLimiterResourceCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TRateLimiterResourceCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kRateLimiterResourceAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TRateLimiterResourceAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kRateLimiterResourceDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TRateLimiterResourceDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kBlockStoreVolumeCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TBlockStoreVolumeCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kBlockStoreVolumeDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TBlockStoreVolumeDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kBlockStoreVolumeAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TBlockStoreVolumeAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kBlockStoreVolumeAssigned:
        return TEventTraits<NKikimrSchemeObjectEvents::TBlockStoreVolumeAssigned>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kFileStoreCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TFileStoreCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kFileStoreDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TFileStoreDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kFileStoreAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TFileStoreAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kSolomonVolumeCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TSolomonVolumeCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kSolomonVolumeDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TSolomonVolumeDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kSolomonVolumeAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TSolomonVolumeAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kBlobDepotCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TBlobDepotCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kRtmrVolumeCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TRtmrVolumeCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kTestShardSetCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TTestShardSetCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kTestShardSetDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TTestShardSetDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::CHANGE_NOT_SET:
        return std::nullopt;
    }
    return std::nullopt;
}

}
