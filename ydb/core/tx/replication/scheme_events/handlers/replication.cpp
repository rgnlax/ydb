#include "replication.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

const char* const NotCarriedReplicationSettings =
    "events of async replications do not carry credentials, consistency and other settings yet";
const char* const NotCarriedTransferSettings =
    "events of transfers do not carry credentials, the consumer and the directory yet";
const char* const NotCarriedTargets = "async_replication_created carries exactly one target, this one has another number";
const char* const NotCarriedDone = "completion of a replication is not published yet";

const TTxEventObject* FindReplication(const TTxEvent& txEvent) {
    return FindObject(txEvent, NKikimrSchemeOp::EPathTypeReplication);
}

const TTxEventObject* FindTransfer(const TTxEvent& txEvent) {
    return FindObject(txEvent, NKikimrSchemeOp::EPathTypeTransfer);
}

TEvent MakeReplicationEvent(const TTxEventObject& object, NKikimrReplicationSchemeEvents::EEventType type) {
    return MakeEvent(object, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_ASYNC_REPLICATION);
}

TEvent MakeTransferEvent(const TTxEventObject& object, NKikimrReplicationSchemeEvents::EEventType type) {
    return MakeEvent(object, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_TRANSFER);
}

TEvent MakeReplicationAltered(const TTxEventObject& replication, bool isPaused) {
    auto event = MakeReplicationEvent(replication, NKikimrReplicationSchemeEvents::ASYNC_REPLICATION_ALTERED);
    auto& altered = *event.MutableAsyncReplicationAltered();
    altered.SetName(GetObjectName(replication));
    altered.MutableChanges()->SetPaused(isPaused);
    return event;
}

TEvent MakeTransferAltered(const TTxEventObject& transfer, bool isPaused) {
    auto event = MakeTransferEvent(transfer, NKikimrReplicationSchemeEvents::TRANSFER_ALTERED);
    auto& altered = *event.MutableTransferAltered();
    altered.SetName(GetObjectName(transfer));
    altered.MutableChanges()->SetPaused(isPaused);
    return event;
}

bool IsPaused(const TTxEventObject& object) {
    return object.GetDescription().GetReplicationDescription().GetState().HasPaused();
}

bool HasRunState(const NKikimrReplication::TReplicationState& state) {
    return state.HasStandBy() || state.HasPaused();
}

TVector<TString> FindNotCarriedChanges(
    const NKikimrSchemeOp::TReplicationDescription& changes,
    const char* notCarriedSettings)
{
    TVector<TString> notCarried;
    if (changes.HasConfig() || changes.HasAlterTransfer()) {
        notCarried.push_back(notCarriedSettings);
    }
    if (changes.GetState().HasDone()) {
        notCarried.push_back(NotCarriedDone);
    }
    return notCarried;
}

bool IsControllerReport(const NKikimrSchemeOp::TModifyScheme& modifyScheme) {
    return modifyScheme.GetInternal() && modifyScheme.GetAlterReplication().GetConfig().HasSchemaSync();
}

}

THandleResult HandleCreateReplication(const TTxEvent& txEvent) {
    const auto* replication = FindReplication(txEvent);
    if (!replication) {
        return MakeNoObjectError(txEvent, "async replication");
    }
    if (!replication->GetDescription().HasReplicationDescription()) {
        return MakeNoDescriptionError(txEvent, *replication);
    }

    THandledTxEvent handled{.NotSupportedChanges = {NotCarriedReplicationSettings}};
    const auto& config = replication->GetDescription().GetReplicationDescription().GetConfig();
    auto event = MakeReplicationEvent(*replication, NKikimrReplicationSchemeEvents::ASYNC_REPLICATION_CREATED);
    auto& created = *event.MutableAsyncReplicationCreated();
    created.SetName(GetObjectName(*replication));
    auto& definition = *created.MutableDefinition();
    definition.SetEndpoint(config.GetSrcConnectionParams().GetEndpoint());
    definition.SetDatabase(config.GetSrcConnectionParams().GetDatabase());
    if (config.GetSpecific().TargetsSize() == 1) {
        const auto& target = config.GetSpecific().GetTargets(0);
        definition.SetSource(target.GetSrcPath());
        definition.SetDestination(target.GetDstPath());
    } else {
        handled.NotSupportedChanges.push_back(NotCarriedTargets);
    }
    handled.Events.push_back(std::move(event));
    if (IsPaused(*replication)) {
        handled.Events.push_back(MakeReplicationAltered(*replication, true));
    }
    return handled;
}

THandleResult HandleAlterReplication(const TTxEvent& txEvent) {
    if (IsControllerReport(txEvent.GetModifyScheme())) {
        return THandledTxEvent{};
    }
    const auto* replication = FindReplication(txEvent);
    if (!replication) {
        return MakeNoObjectError(txEvent, "async replication");
    }

    const auto& changes = txEvent.GetModifyScheme().GetAlterReplication();
    THandledTxEvent handled{.NotSupportedChanges = FindNotCarriedChanges(changes, NotCarriedReplicationSettings)};
    if (HasRunState(changes.GetState())) {
        handled.Events.push_back(MakeReplicationAltered(*replication, changes.GetState().HasPaused()));
    }
    return handled;
}

THandleResult HandleDropReplication(const TTxEvent& txEvent) {
    const auto* replication = FindReplication(txEvent);
    if (!replication) {
        return MakeNoObjectError(txEvent, "async replication");
    }
    auto event = MakeReplicationEvent(*replication, NKikimrReplicationSchemeEvents::ASYNC_REPLICATION_DROPPED);
    event.MutableAsyncReplicationDropped()->SetName(GetObjectName(*replication));
    return THandledTxEvent{.Events = {std::move(event)}};
}

THandleResult HandleCreateTransfer(const TTxEvent& txEvent) {
    const auto* transfer = FindTransfer(txEvent);
    if (!transfer) {
        return MakeNoObjectError(txEvent, "transfer");
    }
    if (!transfer->GetDescription().HasReplicationDescription()) {
        return MakeNoDescriptionError(txEvent, *transfer);
    }

    const auto& config = transfer->GetDescription().GetReplicationDescription().GetConfig();
    const auto& target = config.GetTransferSpecific().GetTarget();
    auto event = MakeTransferEvent(*transfer, NKikimrReplicationSchemeEvents::TRANSFER_CREATED);
    auto& created = *event.MutableTransferCreated();
    created.SetName(GetObjectName(*transfer));
    auto& definition = *created.MutableDefinition();
    definition.SetEndpoint(config.GetSrcConnectionParams().GetEndpoint());
    definition.SetDatabase(config.GetSrcConnectionParams().GetDatabase());
    definition.SetSource(target.GetSrcPath());
    definition.SetDestination(target.GetDstPath());
    definition.SetTransformLambda(target.GetTransformLambda());
    if (config.GetTransferSpecific().HasBatching()) {
        const auto& batching = config.GetTransferSpecific().GetBatching();
        definition.SetBatchSizeBytes(batching.GetBatchSizeBytes());
        definition.SetFlushIntervalMs(batching.GetFlushIntervalMilliSeconds());
    }
    THandledTxEvent handled{.Events = {std::move(event)}, .NotSupportedChanges = {NotCarriedTransferSettings}};
    if (IsPaused(*transfer)) {
        handled.Events.push_back(MakeTransferAltered(*transfer, true));
    }
    return handled;
}

THandleResult HandleAlterTransfer(const TTxEvent& txEvent) {
    const auto* transfer = FindTransfer(txEvent);
    if (!transfer) {
        return MakeNoObjectError(txEvent, "transfer");
    }

    const auto& changes = txEvent.GetModifyScheme().GetAlterReplication();
    THandledTxEvent handled{.NotSupportedChanges = FindNotCarriedChanges(changes, NotCarriedTransferSettings)};
    if (HasRunState(changes.GetState())) {
        handled.Events.push_back(MakeTransferAltered(*transfer, changes.GetState().HasPaused()));
    }
    return handled;
}

THandleResult HandleDropTransfer(const TTxEvent& txEvent) {
    const auto* transfer = FindTransfer(txEvent);
    if (!transfer) {
        return MakeNoObjectError(txEvent, "transfer");
    }
    auto event = MakeTransferEvent(*transfer, NKikimrReplicationSchemeEvents::TRANSFER_DROPPED);
    event.MutableTransferDropped()->SetName(GetObjectName(*transfer));
    return THandledTxEvent{.Events = {std::move(event)}};
}

}
