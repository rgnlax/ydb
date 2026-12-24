#include "changefeed.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TChangefeedDefinition;
using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

const char* const NotCarriedSettings = "changefeed_created does not carry compression and topic settings yet";

TEvent MakeChangefeedEvent(const TTxEventObject& object, NKikimrReplicationSchemeEvents::EEventType type) {
    return MakeEvent(object, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_CHANGEFEED);
}

TChangefeedDefinition MakeDefinition(const NKikimrSchemeOp::TCdcStreamDescription& stream) {
    TChangefeedDefinition definition;
    definition.SetMode(stream.GetMode());
    definition.SetFormat(stream.GetFormat());
    definition.SetVirtualTimestamps(stream.GetVirtualTimestamps());
    definition.SetResolvedTimestampsIntervalMs(stream.GetResolvedTimestampsIntervalMs());
    definition.SetSchemaChanges(stream.GetSchemaChanges());
    definition.SetUserSIDs(stream.GetUserSIDs());
    definition.SetTraceIds(stream.GetTraceIds());
    definition.SetPartitioningMode(stream.GetPartitioningMode());
    definition.SetInitialScan(stream.GetState() == NKikimrSchemeOp::ECdcStreamStateScan);
    definition.SetEnabled(stream.GetState() != NKikimrSchemeOp::ECdcStreamStateDisabled);
    return definition;
}

}

THandleResult HandleCreateChangefeed(const TTxEvent& txEvent) {
    const auto* stream = FindObject(txEvent, NKikimrSchemeOp::EPathTypeCdcStream);
    if (!stream) {
        return MakeNoObjectError(txEvent, "changefeed");
    }
    if (stream->GetIsServiceStream()) {
        return THandledTxEvent{};
    }
    if (!stream->GetDescription().HasCdcStreamDescription()) {
        return MakeNoDescriptionError(txEvent, *stream);
    }

    auto event = MakeChangefeedEvent(*stream, NKikimrReplicationSchemeEvents::CHANGEFEED_CREATED);
    auto& created = *event.MutableChangefeedCreated();
    created.SetName(GetObjectName(*stream));
    *created.MutableTable() = MakeTableRefOf(txEvent, *stream);
    *created.MutableDefinition() = MakeDefinition(stream->GetDescription().GetCdcStreamDescription());
    return THandledTxEvent{.Events = {std::move(event)}, .NotSupportedChanges = {NotCarriedSettings}};
}

THandleResult HandleAlterChangefeed(const TTxEvent& txEvent) {
    const auto* stream = FindObject(txEvent, NKikimrSchemeOp::EPathTypeCdcStream);
    if (!stream) {
        return MakeNoObjectError(txEvent, "changefeed");
    }
    if (stream->GetIsServiceStream() || !txEvent.GetModifyScheme().GetAlterCdcStream().HasDisable()) {
        return THandledTxEvent{};
    }

    auto event = MakeChangefeedEvent(*stream, NKikimrReplicationSchemeEvents::CHANGEFEED_ALTERED);
    auto& altered = *event.MutableChangefeedAltered();
    altered.SetName(GetObjectName(*stream));
    *altered.MutableTable() = MakeTableRefOf(txEvent, *stream);
    altered.MutableChanges()->SetEnabled(false);
    return THandledTxEvent{.Events = {std::move(event)}};
}

THandleResult HandleDropChangefeed(const TTxEvent& txEvent) {
    THandledTxEvent handled;
    for (const auto& object : txEvent.GetObjects()) {
        if (object.GetPathType() != NKikimrSchemeOp::EPathTypeCdcStream || object.GetIsServiceStream()) {
            continue;
        }
        auto& event = handled.Events.emplace_back(
            MakeChangefeedEvent(object, NKikimrReplicationSchemeEvents::CHANGEFEED_DROPPED));
        auto& dropped = *event.MutableChangefeedDropped();
        dropped.SetName(GetObjectName(object));
        *dropped.MutableTable() = MakeTableRefOf(txEvent, object);
    }
    return handled;
}

}
