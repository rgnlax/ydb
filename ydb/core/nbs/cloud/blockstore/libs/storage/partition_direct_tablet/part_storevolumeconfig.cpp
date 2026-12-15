#include "part_database.h"
#include "partition_direct_actor.h"

#include <ydb/core/nbs/cloud/blockstore/config/config.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/region_geometry.h>

#include <util/generic/fwd.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

////////////////////////////////////////////////////////////////////////////////

bool TPartitionActor::PrepareStoreVolumeConfig(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TStoreVolumeConfig& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);

    return true;
}

void TPartitionActor::ExecuteStoreVolumeConfig(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TStoreVolumeConfig& args)
{
    Y_UNUSED(ctx);

    TPartitionDatabase db(tx.DB);
    db.StoreVolumeConfig(args.VolumeConfig);
    if (!DDiskBlockGroupAllocated) {
        return;
    }

    // New vchunks normally use the default placement. For a group that
    // changed membership, rotate over its live hosts and keep the original
    // slot indices until the load transaction compacts them on restart.
    const auto count = [&](const auto& config) {
        return VChunkPerRegionCount * GetRegionCount(
            config.GetPartitions(0).GetBlockCount(),
            config.GetBlockSize(),
            StorageConfig->GetVChunkSize());
    };
    const auto end = count(args.VolumeConfig);
    for (size_t index = count(VolumeConfig); index < end; ++index) {
        const auto groupId =
            GetDirectBlockGroupIndex(index, DefaultVolumeDirectBlockGroupCount);
        const auto& group =
            DirectBlockGroupsConnections.GetDirectBlockGroupConnections(groupId);
        if (group.ConnectionsSize() == DirectBlockGroupHostCount) {
            continue;
        }
        THostMask live;
        for (THostIndex slot = 0; slot < group.ConnectionsSize(); ++slot) {
            if (!group.GetConnections(slot).GetRemovedFromBSC()) {
                live.Set(slot);
            }
        }
        const auto placement =
            TVChunkConfig::MakeDefault(index, live.Count(), DefaultPrimaryCount);
        THostRoles buffers(group.ConnectionsSize());
        THostRoles disks(group.ConnectionsSize());
        THostIndex position = 0;
        for (const auto slot: live) {
            buffers.SetRole(slot, placement.GetPBufferRole(position));
            disks.SetRole(slot, placement.GetDDiskRole(position));
            ++position;
        }
        const auto config = TVChunkConfig::Make(index, buffers, disks, live);
        db.StoreVChunkConfig(config);
        args.NewVChunkConfigs.emplace(index, config);
    }
}

void TPartitionActor::CompleteStoreVolumeConfig(
    const TActorContext& ctx,
    TTxPartition::TStoreVolumeConfig& args)
{
    --PendingVolumeConfigStores;
    VolumeConfig = args.VolumeConfig;
    if (DDiskBlockGroupAllocated) {
        VChunkConfigs.insert(args.NewVChunkConfigs.begin(), args.NewVChunkConfigs.end());
        CompleteVolumeUpdate(ctx);
        return;
    }
    ReplyUpdateVolumeConfig(ctx, VolumeUpdate, NKikimrBlockStore::OK);
    VolumeUpdate.Reset();
    ReportDiskId(ctx);
    Y_ABORT_UNLESS(VolumeConfig.PartitionsSize() == 1);

    AllocateDDiskBlockGroup(ctx);
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
