#include "object_description.h"
#include "sensitive_fields.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>

namespace NKikimr::NSchemeShard {

NKikimrSchemeOp::TDescribePath MakeTxEventDescribeRequest(const TPathId& pathId) {
    NKikimrSchemeOp::TDescribePath request;
    request.SetSchemeshardId(pathId.OwnerId);
    request.SetPathId(pathId.LocalPathId);
    request.SetReturnPartitioningInfo(false);
    auto& options = *request.MutableOptions();
    options.SetReturnPartitioningInfo(false);
    options.SetReturnChildren(false);
    options.SetShowPrivateTable(true);
    return request;
}

TVector<TString> ClearTxEventDescription(NKikimrSchemeOp::TPathDescription& description) {
    description.ClearSelf();
    description.ClearChildren();
    description.ClearTablePartitions();
    description.ClearTablePartitionStats();
    description.ClearTablePartitionMetrics();
    description.ClearTableStats();
    description.ClearTabletMetrics();
    description.ClearBackupProgress();
    description.ClearLastBackupResult();
    description.ClearDomainDescription();
    description.ClearAbandonedTenantsSchemeShards();
    if (description.HasPersQueueGroup()) {
        auto& topic = *description.MutablePersQueueGroup();
        topic.ClearPartitions();
        topic.ClearBalancerTabletID();
        topic.ClearAllocate();
        topic.MutablePQTabletConfig()->ClearPartitions();
        topic.MutablePQTabletConfig()->ClearAllPartitions();
    }
    if (description.HasColumnStoreDescription()) {
        description.MutableColumnStoreDescription()->ClearColumnShards();
    }
    if (description.HasColumnTableDescription() && description.GetColumnTableDescription().HasSharding()) {
        description.MutableColumnTableDescription()->MutableSharding()->ClearColumnShards();
    }
    return ClearTxEventSecrets(description);
}

}
