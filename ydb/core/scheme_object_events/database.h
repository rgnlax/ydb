#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>

namespace NKikimr::NSchemeObjectEvents {

inline NKikimrSchemeOp::TReplicateDatabase& SetDatabaseReplicationOwner(
        NKikimrSchemeOp::TModifyScheme& tx, const TString& owner)
{
    auto& condition = *tx.AddApplyIf();
    condition.SetPathId(0);
    auto& guard = *condition.MutableReplicateDatabase();
    guard.SetOperationType(tx.GetOperationType());
    guard.SetReplicationOwner(owner);
    if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateSubDomain
        || tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateExtSubDomain)
    {
        tx.SetFailOnExist(true);
    }
    return guard;
}

inline const NKikimrSchemeOp::TReplicateDatabase* GetDatabaseReplicationGuard(const NKikimrSchemeOp::TModifyScheme& tx) {
    for (const auto& condition : tx.GetApplyIf()) {
        if (condition.HasReplicateDatabase()) {
            return &condition.GetReplicateDatabase();
        }
    }
    return nullptr;
}

inline const NKikimrReplication::TReplicationDefaults::TExistingDatabaseMapping* FindExistingDatabaseMapping(
        const NKikimrReplication::TReplicationDefaults& config, const NKikimrSchemeOp::TReplicateDatabase& guard,
        const TString& destination, const TPathId& destinationId)
{
    if (!destinationId || !guard.GetSourceId().GetOwnerId() || !guard.GetSourceId().GetLocalId()
        || guard.GetSourceEndpoint().empty() || guard.GetSourceDatabase().empty() || destination.empty())
    {
        return nullptr;
    }
    const NKikimrReplication::TReplicationDefaults::TExistingDatabaseMapping* match = nullptr;
    for (const auto& mapping : config.GetExistingDatabaseMappings()) {
        if (mapping.GetSourceEndpoint() == guard.GetSourceEndpoint()
            && mapping.GetSourceDatabase() == guard.GetSourceDatabase()
            && mapping.GetDestinationDatabase() == destination)
        {
            if (match || !mapping.GetDestinationOwner()
                || TPathId::FromProto(mapping.GetSourceId()) != TPathId::FromProto(guard.GetSourceId())
                || TPathId::FromProto(mapping.GetDestinationId()) != destinationId)
            {
                return nullptr;
            }
            match = &mapping;
        }
    }
    return match;
}

}
