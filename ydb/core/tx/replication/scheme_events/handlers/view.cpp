#include "view.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/yql_translation_settings.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

TEvent MakeViewEvent(const TTxEventObject& object, NKikimrReplicationSchemeEvents::EEventType type) {
    return MakeEvent(object, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_VIEW);
}

NKikimrReplicationSchemeEvents::TViewDefinition MakeViewDefinition(const NKikimrSchemeOp::TViewDescription& view) {
    NKikimrReplicationSchemeEvents::TViewDefinition definition;
    definition.SetQueryText(view.GetQueryText());
    const auto& context = view.GetCapturedContext();
    if (context.HasPathPrefix()) {
        definition.SetPathPrefix(context.GetPathPrefix());
    }
    if (context.HasSyntaxVersion()) {
        definition.SetSyntaxVersion(context.GetSyntaxVersion());
    }
    if (context.HasAnsiLexer()) {
        definition.SetAnsiLexer(context.GetAnsiLexer());
    }
    if (context.HasPgParser()) {
        definition.SetPgParser(context.GetPgParser());
    }
    *definition.MutablePragmas() = context.GetPragmas();
    return definition;
}

}

THandleResult HandleView(const TTxEvent& txEvent) {
    const auto* view = FindObject(txEvent, NKikimrSchemeOp::EPathTypeView);
    if (!view) {
        return MakeNoObjectError(txEvent, "view");
    }

    switch (static_cast<NSchemeShard::ETxType>(view->GetTxType())) {
        case NSchemeShard::TxCreateView: {
            if (!view->GetDescription().HasViewDescription()) {
                return MakeNoDescriptionError(txEvent, *view);
            }
            auto event = MakeViewEvent(*view, NKikimrReplicationSchemeEvents::VIEW_CREATED);
            auto& created = *event.MutableViewCreated();
            created.SetName(GetObjectName(*view));
            *created.MutableDefinition() = MakeViewDefinition(view->GetDescription().GetViewDescription());
            return THandledTxEvent{.Events = {std::move(event)}};
        }
        case NSchemeShard::TxDropView: {
            auto event = MakeViewEvent(*view, NKikimrReplicationSchemeEvents::VIEW_DROPPED);
            event.MutableViewDropped()->SetName(GetObjectName(*view));
            return THandledTxEvent{.Events = {std::move(event)}};
        }
        default:
            return MakeUnexpectedTxTypeError(txEvent, *view);
    }
}

}
