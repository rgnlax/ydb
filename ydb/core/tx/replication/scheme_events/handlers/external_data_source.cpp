#include "external_data_source.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

const char* const NotCarriedSettings =
    "events of external data sources do not carry the source type, authorization and properties yet";

TEvent MakeDataSourceEvent(const TTxEventObject& object, NKikimrReplicationSchemeEvents::EEventType type) {
    return MakeEvent(object, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_EXTERNAL_DATA_SOURCE);
}

}

THandleResult HandleExternalDataSource(const TTxEvent& txEvent) {
    const auto* source = FindObject(txEvent, NKikimrSchemeOp::EPathTypeExternalDataSource);
    if (!source) {
        return MakeNoObjectError(txEvent, "external data source");
    }

    switch (static_cast<NSchemeShard::ETxType>(source->GetTxType())) {
        case NSchemeShard::TxCreateExternalDataSource: {
            if (!source->GetDescription().HasExternalDataSourceDescription()) {
                return MakeNoDescriptionError(txEvent, *source);
            }
            auto event = MakeDataSourceEvent(*source, NKikimrReplicationSchemeEvents::EXTERNAL_DATA_SOURCE_CREATED);
            auto& created = *event.MutableExternalDataSourceCreated();
            created.SetName(GetObjectName(*source));
            created.MutableDefinition()->SetLocation(
                source->GetDescription().GetExternalDataSourceDescription().GetLocation());
            return THandledTxEvent{.Events = {std::move(event)}, .NotSupportedChanges = {NotCarriedSettings}};
        }
        case NSchemeShard::TxAlterExternalDataSource: {
            auto event = MakeDataSourceEvent(*source, NKikimrReplicationSchemeEvents::EXTERNAL_DATA_SOURCE_ALTERED);
            auto& altered = *event.MutableExternalDataSourceAltered();
            altered.SetName(GetObjectName(*source));
            altered.MutableChanges()->SetLocation(
                txEvent.GetModifyScheme().GetCreateExternalDataSource().GetLocation());
            return THandledTxEvent{.Events = {std::move(event)}, .NotSupportedChanges = {NotCarriedSettings}};
        }
        case NSchemeShard::TxDropExternalDataSource: {
            auto event = MakeDataSourceEvent(*source, NKikimrReplicationSchemeEvents::EXTERNAL_DATA_SOURCE_DROPPED);
            event.MutableExternalDataSourceDropped()->SetName(GetObjectName(*source));
            return THandledTxEvent{.Events = {std::move(event)}};
        }
        default:
            return MakeUnexpectedTxTypeError(txEvent, *source);
    }
}

}
