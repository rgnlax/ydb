#include "dispatcher.h"
#include "operation_rules.h"
#include "tx_event_objects.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/handlers/directory.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

TError MakeUnknownOperationError(const NKikimrScheme::TTxEvent& txEvent) {
    if (!txEvent.HasOperationType()) {
        return {Ydb::StatusIds::UNSUPPORTED, "SchemeShard has not reported the operation type"};
    }
    return {
        Ydb::StatusIds::UNSUPPORTED,
        TStringBuilder() << "SchemeShard reports operation type " << txEvent.GetOperationType()
                         << " unknown to this version",
    };
}

bool IsPartOfTable(const NKikimrScheme::TTxEventObject& object) {
    return object.GetParentPathType() == NKikimrSchemeOp::EPathTypeTable
        || object.GetParentPathType() == NKikimrSchemeOp::EPathTypeTableIndex;
}

bool HasOnlyServiceTables(const NKikimrScheme::TTxEvent& txEvent) {
    const auto& objects = txEvent.GetObjects();
    return AnyOf(objects, [](const auto& object) { return object.GetIsServiceTable(); })
        && AllOf(objects, [](const auto& object) { return object.GetIsServiceTable() || IsPartOfTable(object); });
}

bool HasOnlyTemporaryObjects(const NKikimrScheme::TTxEvent& txEvent) {
    return txEvent.ObjectsSize() > 0 && AllOf(txEvent.GetObjects(), [&](const auto& object) {
        return IsTemporaryPath(txEvent, object.GetPath());
    });
}

bool HasNothingToPublish(const NKikimrScheme::TTxEvent& txEvent) {
    return txEvent.GetAborted() || HasOnlyServiceTables(txEvent) || HasOnlyTemporaryObjects(txEvent);
}

THandleResult ApplyRule(const TOperationRule& rule, const NKikimrScheme::TTxEvent& txEvent) {
    return rule.Rule == EOperationRule::Publish
        ? rule.Handler(txEvent)
        : THandledTxEvent{.NotSupportedChanges = {rule.Reason}};
}

}

THandleResult HandleTxEvent(const NKikimrScheme::TTxEvent& txEvent) {
    const auto* rule = txEvent.HasOperationType() ? FindOperationRule(txEvent.GetOperationType()) : nullptr;
    if (!rule) {
        return MakeUnknownOperationError(txEvent);
    }
    if (rule->Rule == EOperationRule::Skip || HasNothingToPublish(txEvent)) {
        return THandledTxEvent{};
    }

    auto result = ApplyRule(*rule, txEvent);
    if (auto* handled = std::get_if<THandledTxEvent>(&result)) {
        for (auto& event : MakeCreatedDirectories(txEvent)) {
            handled->Events.push_back(std::move(event));
        }
    }
    return result;
}

}
