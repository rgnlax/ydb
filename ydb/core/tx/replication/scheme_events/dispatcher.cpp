#include "dispatcher.h"
#include "operation_rules.h"
#include "tx_event_objects.h"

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

bool HasCreatedDirectory(const NKikimrScheme::TTxEvent& txEvent) {
    return AnyOf(txEvent.GetObjects(), [](const auto& object) {
        return HasTxType(object, NSchemeShard::TxMkDir);
    });
}

}

THandleResult HandleTxEvent(const NKikimrScheme::TTxEvent& txEvent) {
    const auto* rule = txEvent.HasOperationType() ? FindOperationRule(txEvent.GetOperationType()) : nullptr;
    if (!rule) {
        return MakeUnknownOperationError(txEvent);
    }
    if (txEvent.GetAborted()) {
        return THandledTxEvent{};
    }

    switch (rule->Rule) {
        case EOperationRule::Skip:
            return THandledTxEvent{};
        case EOperationRule::ReportNotSupported:
            return THandledTxEvent{.NotSupportedChanges = {rule->Reason}};
        case EOperationRule::Publish: {
            auto result = rule->Handler(txEvent);
            if (auto* handled = std::get_if<THandledTxEvent>(&result); handled && HasCreatedDirectory(txEvent)) {
                handled->NotSupportedChanges.push_back("directory_created is not published yet");
            }
            return result;
        }
    }
}

}
