#pragma once

#include "schemeshard__scheme_object_events.h"

#include <ydb/core/base/auth.h>
#include <ydb/core/base/path.h>

namespace NKikimr::NSchemeShard {

inline bool CanPublishReplication(const NKikimrReplication::TReplicationConfig& config, const TPath& path) {
    const auto& connection = config.GetSrcConnectionParams();
    if (!connection.HasOAuthToken() || connection.GetOAuthToken().GetToken() != BUILTIN_ACL_ROOT
        || connection.GetOAuthToken().HasTokenSecretName() || connection.GetEnableSsl() || connection.HasCaCert()
        || !config.GetConsistencySettings().HasRow() || !config.GetInitialScan()
        || config.GetSchemaSync().GetEnabled() || config.HasBootstrap() || config.GetAvailabilityPeriod().HasDuration())
    {
        return false;
    }

    const auto parent = path.Parent().PathString();
    if (config.HasTransferSpecific()) {
        const auto& target = config.GetTransferSpecific().GetTarget();
        return target.HasDstPath() && ExtractParent(target.GetDstPath()) == parent
            && !target.HasDirectoryPath() && target.GetConsumerName().empty();
    }
    if (!config.HasSpecific() || config.GetSpecific().TargetsSize() != 1) {
        return false;
    }
    const auto& target = config.GetSpecific().GetTargets(0);
    return ExtractParent(target.GetDstPath()) == parent;
}

inline void PublishReplicationCreated(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path,
        const TReplicationInfo& info)
{
    const auto& config = info.Description.GetConfig();
    if (!context.SS->AreSchemeObjectEventsEnabledFor(path) || !CanPublishReplication(config, path)) {
        return;
    }
    const auto fill = [&](auto& change, const auto& target) {
        change.SetEndpoint(config.GetSrcConnectionParams().GetEndpoint());
        change.SetDatabase(config.GetSrcConnectionParams().GetDatabase());
        change.SetSource(target.GetSrcPath());
        change.SetDestination(TString(ExtractBase(target.GetDstPath())));
    };
    if (config.HasTransferSpecific()) {
        const auto& transfer = config.GetTransferSpecific();
        NKikimrSchemeObjectEvents::TTransferCreated change;
        const auto output = TPath::Resolve(transfer.GetTarget().GetDstPath(), context.SS);
        if (!output.IsResolved() || output.IsDeleted() || !output->IsTable()) {
            return;
        }
        fill(change, transfer.GetTarget());
        change.SetOutputId(output.Base()->PathId.LocalPathId);
        change.SetTransformLambda(transfer.GetTarget().GetTransformLambda());
        change.SetBatchSizeBytes(transfer.GetBatching().GetBatchSizeBytes());
        change.SetFlushIntervalMilliSeconds(transfer.GetBatching().GetFlushIntervalMilliSeconds());
        PublishSchemeObjectEvent(context, db, path, info.AlterVersion, std::move(change));
    } else {
        NKikimrSchemeObjectEvents::TAsyncReplicationCreated change;
        fill(change, config.GetSpecific().GetTargets(0));
        PublishSchemeObjectEvent(context, db, path, info.AlterVersion, std::move(change));
    }
}

}
