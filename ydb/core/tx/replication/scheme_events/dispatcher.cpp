#include "dispatcher.h"
#include "operation_rules.h"
#include "tx_event_objects.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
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

bool IsServiceObject(const NKikimrScheme::TTxEvent& txEvent, const NKikimrScheme::TTxEventObject& object) {
    return object.GetIsServiceTable()
        || object.GetIsServiceObject()
        || (object.GetPathType() != NKikimrSchemeOp::EPathTypeResourcePool && IsServicePath(txEvent, object.GetPath()));
}

bool HasOnlyServiceObjects(const NKikimrScheme::TTxEvent& txEvent) {
    const auto isService = [&](const auto& object) {
        return IsServiceObject(txEvent, object);
    };
    return AnyOf(txEvent.GetObjects(), isService) && AllOf(txEvent.GetObjects(), [&](const auto& object) {
        return isService(object) || IsPartOfTable(object);
    });
}

bool IsHandled(const TOperationRule& rule, const THandledTxEvent& handled) {
    return rule.Handler == &HandleOnlyDirectories
        || !handled.Events.empty()
        || !handled.NotSupportedChanges.empty();
}

bool HasGrantsOfCreatedObject(const NKikimrScheme::TTxEvent& txEvent) {
    return txEvent.GetOperationType() != static_cast<ui32>(NKikimrSchemeOp::ESchemeOpModifyACL)
        && !txEvent.GetModifyScheme().GetModifyACL().GetDiffACL().empty();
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
    if (rule->Rule == EOperationRule::Skip || txEvent.GetAborted() || HasOnlyServiceObjects(txEvent)) {
        return THandledTxEvent{};
    }

    auto result = ApplyRule(*rule, txEvent);
    if (auto* handled = std::get_if<THandledTxEvent>(&result); handled && IsHandled(*rule, *handled)) {
        for (auto& event : MakeCreatedDirectories(txEvent)) {
            handled->Events.push_back(std::move(event));
        }
        if (!handled->Events.empty() && HasGrantsOfCreatedObject(txEvent)) {
            handled->NotSupportedChanges.push_back("grants given at creation are not published yet");
        }
    }
    return result;
}

}
