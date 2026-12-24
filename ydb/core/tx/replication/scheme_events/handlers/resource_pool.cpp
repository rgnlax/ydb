#include "resource_pool.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/resource_pools/resource_pool_settings.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;

const NKikimrScheme::TTxEventObject* FindResourcePool(const NKikimrScheme::TTxEvent& txEvent) {
    return FindObject(txEvent, NKikimrSchemeOp::EPathTypeResourcePool);
}

TEvent MakePoolEvent(
    const NKikimrScheme::TTxEventObject& pool,
    NKikimrReplicationSchemeEvents::EEventType type)
{
    return MakeEvent(pool, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_RESOURCE_POOL);
}

}

THandleResult HandleCreateResourcePool(const NKikimrScheme::TTxEvent& txEvent) {
    const auto* pool = FindResourcePool(txEvent);
    if (!pool) {
        return MakeNoObjectError(txEvent, "resource pool");
    }
    if (GetObjectName(*pool) == NResourcePool::DEFAULT_POOL_ID && !txEvent.GetIsResync()) {
        return THandledTxEvent{};
    }
    if (!pool->GetDescription().HasResourcePoolDescription()) {
        return MakeNoDescriptionError(txEvent, *pool);
    }

    auto event = MakePoolEvent(*pool, NKikimrReplicationSchemeEvents::RESOURCE_POOL_CREATED);
    auto& created = *event.MutableResourcePoolCreated();
    created.SetName(GetObjectName(*pool));
    *created.MutableDatabase() = MakeDatabaseRef(txEvent);
    *created.MutableDefinition()->MutableProperties() =
        pool->GetDescription().GetResourcePoolDescription().GetProperties().GetProperties();
    return THandledTxEvent{.Events = {std::move(event)}};
}

THandleResult HandleAlterResourcePool(const NKikimrScheme::TTxEvent& txEvent) {
    const auto* pool = FindResourcePool(txEvent);
    if (!pool) {
        return MakeNoObjectError(txEvent, "resource pool");
    }

    auto event = MakePoolEvent(*pool, NKikimrReplicationSchemeEvents::RESOURCE_POOL_ALTERED);
    auto& altered = *event.MutableResourcePoolAltered();
    altered.SetName(GetObjectName(*pool));
    *altered.MutableDatabase() = MakeDatabaseRef(txEvent);
    *altered.MutableChanges()->MutableProperties() =
        txEvent.GetModifyScheme().GetCreateResourcePool().GetProperties().GetProperties();
    return THandledTxEvent{.Events = {std::move(event)}};
}

THandleResult HandleDropResourcePool(const NKikimrScheme::TTxEvent& txEvent) {
    const auto* pool = FindResourcePool(txEvent);
    if (!pool) {
        return MakeNoObjectError(txEvent, "resource pool");
    }

    auto event = MakePoolEvent(*pool, NKikimrReplicationSchemeEvents::RESOURCE_POOL_DROPPED);
    auto& dropped = *event.MutableResourcePoolDropped();
    dropped.SetName(GetObjectName(*pool));
    *dropped.MutableDatabase() = MakeDatabaseRef(txEvent);
    return THandledTxEvent{.Events = {std::move(event)}};
}

}
