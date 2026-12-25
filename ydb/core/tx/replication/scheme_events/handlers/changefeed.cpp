#include "changefeed.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TChangefeedDefinition;
using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

const char* const NotPublishedForIndexes = "events of changefeeds are not published yet for index tables";
const char* const NotCarriedSettings = "changefeed_created does not carry compression and topic settings yet";

TEvent MakeChangefeedEvent(const TTxEventObject& object, NKikimrReplicationSchemeEvents::EEventType type) {
    return MakeEvent(object, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_CHANGEFEED);
}

bool IsServiceChangefeed(const TTxEvent& txEvent, const TTxEventObject& stream) {
    const auto* table = FindParent(txEvent, stream);
    return stream.GetIsServiceStream() || (table && table->GetIsServiceTable());
}

bool IsOnIndexTable(const TTxEvent& txEvent, const TTxEventObject& stream) {
    const auto* table = FindParent(txEvent, stream);
    return table && table->GetParentPathType() == NKikimrSchemeOp::EPathTypeTableIndex;
}

const NKikimrSchemeOp::TCdcStreamDescription* FindDescription(const TTxEventObject& table, const TString& streamName) {
    return FindIfPtr(table.GetDescription().GetTable().GetCdcStreams(), [&](const auto& stream) {
        return stream.GetName() == streamName;
    });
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
    if (IsServiceChangefeed(txEvent, *stream)) {
        return THandledTxEvent{};
    }
    if (IsOnIndexTable(txEvent, *stream)) {
        return THandledTxEvent{.NotSupportedChanges = {NotPublishedForIndexes}};
    }
    const auto* table = FindParent(txEvent, *stream);
    if (!table) {
        return MakeNoObjectError(txEvent, "table of a changefeed");
    }
    const auto* description = FindDescription(*table, GetObjectName(*stream));
    if (!description) {
        return MakeNoDescriptionError(txEvent, *stream);
    }

    auto event = MakeChangefeedEvent(*stream, NKikimrReplicationSchemeEvents::CHANGEFEED_CREATED);
    auto& created = *event.MutableChangefeedCreated();
    created.SetName(GetObjectName(*stream));
    *created.MutableTable() = MakeTableRefOf(txEvent, *stream);
    *created.MutableDefinition() = MakeDefinition(*description);
    return THandledTxEvent{.Events = {std::move(event)}, .NotSupportedChanges = {NotCarriedSettings}};
}

THandleResult HandleAlterChangefeed(const TTxEvent& txEvent) {
    const auto* stream = FindObject(txEvent, NKikimrSchemeOp::EPathTypeCdcStream);
    if (!stream) {
        return MakeNoObjectError(txEvent, "changefeed");
    }
    if (IsServiceChangefeed(txEvent, *stream) || !txEvent.GetModifyScheme().GetAlterCdcStream().HasDisable()) {
        return THandledTxEvent{};
    }
    if (IsOnIndexTable(txEvent, *stream)) {
        return THandledTxEvent{.NotSupportedChanges = {NotPublishedForIndexes}};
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
        if (object.GetPathType() != NKikimrSchemeOp::EPathTypeCdcStream || IsServiceChangefeed(txEvent, object)) {
            continue;
        }
        if (IsOnIndexTable(txEvent, object)) {
            handled.NotSupportedChanges.push_back(NotPublishedForIndexes);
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
