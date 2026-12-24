#include "external_table.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/scheme/protos/pathid.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

const char* const NotCarriedSettings = "events of external tables do not carry the data format and partitioning yet";

TEvent MakeExternalTableEvent(const TTxEventObject& object, NKikimrReplicationSchemeEvents::EEventType type) {
    return MakeEvent(object, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_EXTERNAL_TABLE);
}

NKikimrReplicationSchemeEvents::TEntityRef MakeDataSourceRef(const TTxEventObject& table) {
    NKikimrReplicationSchemeEvents::TEntityRef source;
    source.SetType(NKikimrReplicationSchemeEvents::ENTITY_TYPE_EXTERNAL_DATA_SOURCE);
    if (table.HasSourcePathId()) {
        source.SetId(MakeEntityId(table.GetSourcePathId()));
    }
    source.SetPath(table.HasSourcePath()
        ? table.GetSourcePath()
        : table.GetDescription().GetExternalTableDescription().GetDataSourcePath());
    source.SetPathType(NKikimrSchemeOp::EPathTypeExternalDataSource);
    return source;
}

NKikimrReplicationSchemeEvents::TExternalTableSettings MakeSettings(
    const NKikimrSchemeOp::TExternalTableDescription& table)
{
    NKikimrReplicationSchemeEvents::TExternalTableSettings settings;
    settings.SetLocation(table.GetLocation());
    for (const auto& description : table.GetColumns()) {
        auto& column = *settings.AddColumns();
        column.SetId(description.GetId());
        column.SetName(description.GetName());
        column.SetType(description.GetType());
        column.SetNotNull(description.GetNotNull());
    }
    return settings;
}

}

THandleResult HandleExternalTable(const TTxEvent& txEvent) {
    const auto* table = FindObject(txEvent, NKikimrSchemeOp::EPathTypeExternalTable);
    if (!table) {
        return MakeNoObjectError(txEvent, "external table");
    }
    if (HasTxType(*table, NSchemeShard::TxDropExternalTable)) {
        auto event = MakeExternalTableEvent(*table, NKikimrReplicationSchemeEvents::EXTERNAL_TABLE_DROPPED);
        auto& dropped = *event.MutableExternalTableDropped();
        dropped.SetName(GetObjectName(*table));
        *dropped.MutableDataSource() = MakeDataSourceRef(*table);
        return THandledTxEvent{.Events = {std::move(event)}};
    }
    if (!table->GetDescription().HasExternalTableDescription()) {
        return MakeNoDescriptionError(txEvent, *table);
    }

    const auto& description = table->GetDescription().GetExternalTableDescription();
    switch (static_cast<NSchemeShard::ETxType>(table->GetTxType())) {
        case NSchemeShard::TxCreateExternalTable: {
            auto event = MakeExternalTableEvent(*table, NKikimrReplicationSchemeEvents::EXTERNAL_TABLE_CREATED);
            auto& created = *event.MutableExternalTableCreated();
            created.SetName(GetObjectName(*table));
            *created.MutableDataSource() = MakeDataSourceRef(*table);
            *created.MutableDefinition() = MakeSettings(description);
            return THandledTxEvent{.Events = {std::move(event)}, .NotSupportedChanges = {NotCarriedSettings}};
        }
        case NSchemeShard::TxAlterExternalTable: {
            auto event = MakeExternalTableEvent(*table, NKikimrReplicationSchemeEvents::EXTERNAL_TABLE_ALTERED);
            auto& altered = *event.MutableExternalTableAltered();
            altered.SetName(GetObjectName(*table));
            *altered.MutableDataSource() = MakeDataSourceRef(*table);
            *altered.MutableChanges() = MakeSettings(description);
            return THandledTxEvent{.Events = {std::move(event)}, .NotSupportedChanges = {NotCarriedSettings}};
        }
        default:
            return MakeUnexpectedTxTypeError(txEvent, *table);
    }
}

}
