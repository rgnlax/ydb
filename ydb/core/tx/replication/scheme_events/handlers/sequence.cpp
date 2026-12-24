#include "sequence.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

TEvent MakeSequenceEvent(const TTxEventObject& object, NKikimrReplicationSchemeEvents::EEventType type) {
    return MakeEvent(object, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_SEQUENCE);
}

NKikimrReplicationSchemeEvents::TSequenceSettings MakeSettings(const NKikimrSchemeOp::TSequenceDescription& sequence) {
    NKikimrReplicationSchemeEvents::TSequenceSettings settings;
    if (sequence.HasMinValue()) {
        settings.SetMinValue(sequence.GetMinValue());
    }
    if (sequence.HasMaxValue()) {
        settings.SetMaxValue(sequence.GetMaxValue());
    }
    if (sequence.HasStartValue()) {
        settings.SetStartValue(sequence.GetStartValue());
    }
    if (sequence.HasCache()) {
        settings.SetCache(sequence.GetCache());
    }
    if (sequence.HasIncrement()) {
        settings.SetIncrement(sequence.GetIncrement());
    }
    if (sequence.HasCycle()) {
        settings.SetCycle(sequence.GetCycle());
    }
    if (sequence.HasDataType()) {
        settings.SetDataType(sequence.GetDataType());
    }
    return settings;
}

bool IsStepOfIndexBuild(const TTxEvent& txEvent, const TTxEventObject& sequence) {
    return txEvent.GetModifyScheme().GetInternal() && sequence.GetParentPathType() == NKikimrSchemeOp::EPathTypeTable;
}

void SetNextValue(
    NKikimrReplicationSchemeEvents::TSequenceSettings& settings,
    const NKikimrSchemeOp::TSequenceDescription::TSetVal& setVal)
{
    settings.SetNextValue(setVal.GetNextValue());
    if (setVal.HasNextUsed()) {
        settings.SetNextUsed(setVal.GetNextUsed());
    }
}

}

THandleResult HandleSequence(const TTxEvent& txEvent) {
    const auto* sequence = FindObject(txEvent, NKikimrSchemeOp::EPathTypeSequence);
    if (!sequence) {
        return MakeNoObjectError(txEvent, "sequence");
    }
    if (IsStepOfIndexBuild(txEvent, *sequence)) {
        return THandledTxEvent{};
    }
    if (HasTxType(*sequence, NSchemeShard::TxDropSequence)) {
        auto event = MakeSequenceEvent(*sequence, NKikimrReplicationSchemeEvents::SEQUENCE_DROPPED);
        event.MutableSequenceDropped()->SetName(GetObjectName(*sequence));
        return THandledTxEvent{.Events = {std::move(event)}};
    }
    if (!sequence->GetDescription().HasSequenceDescription()) {
        return MakeNoDescriptionError(txEvent, *sequence);
    }

    const auto& description = sequence->GetDescription().GetSequenceDescription();
    const auto& request = txEvent.GetModifyScheme().GetSequence();
    switch (static_cast<NSchemeShard::ETxType>(sequence->GetTxType())) {
        case NSchemeShard::TxCreateSequence: {
            auto event = MakeSequenceEvent(*sequence, NKikimrReplicationSchemeEvents::SEQUENCE_CREATED);
            auto& created = *event.MutableSequenceCreated();
            created.SetName(GetObjectName(*sequence));
            *created.MutableDefinition() = MakeSettings(description);
            if (request.HasSetVal()) {
                SetNextValue(*created.MutableDefinition(), request.GetSetVal());
            }
            THandledTxEvent handled{.Events = {std::move(event)}};
            if (txEvent.GetIsResync()) {
                handled.NotSupportedChanges.push_back("sequence_upserted does not carry the next value yet");
            }
            return handled;
        }
        case NSchemeShard::TxAlterSequence: {
            auto event = MakeSequenceEvent(*sequence, NKikimrReplicationSchemeEvents::SEQUENCE_ALTERED);
            auto& altered = *event.MutableSequenceAltered();
            altered.SetName(GetObjectName(*sequence));
            *altered.MutableChanges() = MakeSettings(request);
            if (request.GetRestart() && request.HasSetVal()) {
                SetNextValue(*altered.MutableChanges(), request.GetSetVal());
            } else if (request.GetRestart()) {
                altered.MutableChanges()->SetNextValue(description.GetStartValue());
            }
            return THandledTxEvent{.Events = {std::move(event)}};
        }
        default:
            return MakeUnexpectedTxTypeError(txEvent, *sequence);
    }
}

}
