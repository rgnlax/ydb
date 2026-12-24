#include "streaming_query.h"

#include <ydb/core/kqp/gateway/behaviour/streaming_query/common/utils.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

using TMeta = NKqp::TStreamingQueryMeta;

const char* const NotCarriedSettings = "events of streaming queries do not carry the run state and other settings yet";

TEvent MakeQueryEvent(const TTxEventObject& object, NKikimrReplicationSchemeEvents::EEventType type) {
    return MakeEvent(object, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_STREAMING_QUERY);
}

TString GetProperty(const NKikimrSchemeOp::TStreamingQueryDescription& query, const TString& name) {
    const auto& properties = query.GetProperties().GetProperties();
    const auto property = properties.find(name);
    return property != properties.end() ? TString(property->second) : TString();
}

bool IsServiceRequest(const NKikimrSchemeOp::TModifyScheme& modifyScheme) {
    return modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterStreamingQuery
        && (modifyScheme.GetReplaceIfExists()
            || GetProperty(modifyScheme.GetCreateStreamingQuery(), TMeta::TProperties::InflightOperation)
                == TMeta::TOperations::Drop);
}

}

THandleResult HandleStreamingQuery(const TTxEvent& txEvent) {
    if (IsServiceRequest(txEvent.GetModifyScheme())) {
        return THandledTxEvent{};
    }
    const auto* query = FindObject(txEvent, NKikimrSchemeOp::EPathTypeStreamingQuery);
    if (!query) {
        return MakeNoObjectError(txEvent, "streaming query");
    }

    switch (static_cast<NSchemeShard::ETxType>(query->GetTxType())) {
        case NSchemeShard::TxCreateStreamingQuery: {
            if (!query->GetDescription().HasStreamingQueryDescription()) {
                return MakeNoDescriptionError(txEvent, *query);
            }
            auto event = MakeQueryEvent(*query, NKikimrReplicationSchemeEvents::STREAMING_QUERY_CREATED);
            auto& created = *event.MutableStreamingQueryCreated();
            created.SetName(GetObjectName(*query));
            created.MutableDefinition()->SetQueryText(GetProperty(
                query->GetDescription().GetStreamingQueryDescription(), TMeta::TSqlSettings::QUERY_TEXT_FEATURE));
            return THandledTxEvent{.Events = {std::move(event)}, .NotSupportedChanges = {NotCarriedSettings}};
        }
        case NSchemeShard::TxAlterStreamingQuery: {
            auto event = MakeQueryEvent(*query, NKikimrReplicationSchemeEvents::STREAMING_QUERY_ALTERED);
            auto& altered = *event.MutableStreamingQueryAltered();
            altered.SetName(GetObjectName(*query));
            altered.MutableChanges()->SetQueryText(GetProperty(
                txEvent.GetModifyScheme().GetCreateStreamingQuery(), TMeta::TSqlSettings::QUERY_TEXT_FEATURE));
            return THandledTxEvent{.Events = {std::move(event)}, .NotSupportedChanges = {NotCarriedSettings}};
        }
        case NSchemeShard::TxDropStreamingQuery: {
            auto event = MakeQueryEvent(*query, NKikimrReplicationSchemeEvents::STREAMING_QUERY_DROPPED);
            event.MutableStreamingQueryDropped()->SetName(GetObjectName(*query));
            return THandledTxEvent{.Events = {std::move(event)}};
        }
        default:
            return MakeUnexpectedTxTypeError(txEvent, *query);
    }
}

}
