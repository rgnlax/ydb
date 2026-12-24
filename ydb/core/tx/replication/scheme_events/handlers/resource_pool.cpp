#include "resource_pool.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

#include <util/string/builder.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;

const NKikimrScheme::TTxEventObject* FindResourcePool(const NKikimrScheme::TTxEvent& txEvent) {
    for (const auto& object : txEvent.GetObjects()) {
        if (object.GetPathType() == NKikimrSchemeOp::EPathTypeResourcePool) {
            return &object;
        }
    }
    return nullptr;
}

TError MakeNoResourcePoolError(const NKikimrScheme::TTxEvent& txEvent) {
    return {
        Ydb::StatusIds::INTERNAL_ERROR,
        TStringBuilder() << "Tx event " << txEvent.GetSeqNo() << " has no resource pool to describe",
    };
}

TEvent MakeEvent(
    const NKikimrScheme::TTxEventObject& pool,
    NKikimrReplicationSchemeEvents::EEventType type)
{
    TEvent event;
    event.SetEventType(type);
    *event.MutableEntity() = MakeEntityRef(pool, NKikimrReplicationSchemeEvents::ENTITY_TYPE_RESOURCE_POOL);
    return event;
}

}

THandleResult HandleCreateResourcePool(const NKikimrScheme::TTxEvent& txEvent) {
    const auto* pool = FindResourcePool(txEvent);
    if (!pool || !pool->GetDescription().HasResourcePoolDescription()) {
        return MakeNoResourcePoolError(txEvent);
    }

    auto event = MakeEvent(*pool, NKikimrReplicationSchemeEvents::RESOURCE_POOL_CREATED);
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
        return MakeNoResourcePoolError(txEvent);
    }

    auto event = MakeEvent(*pool, NKikimrReplicationSchemeEvents::RESOURCE_POOL_ALTERED);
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
        return MakeNoResourcePoolError(txEvent);
    }

    auto event = MakeEvent(*pool, NKikimrReplicationSchemeEvents::RESOURCE_POOL_DROPPED);
    auto& dropped = *event.MutableResourcePoolDropped();
    dropped.SetName(GetObjectName(*pool));
    *dropped.MutableDatabase() = MakeDatabaseRef(txEvent);
    return THandledTxEvent{.Events = {std::move(event)}};
}

}
