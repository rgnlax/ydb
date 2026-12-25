#include "event_numbering.h"

#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>
#include <ydb/core/tx/schemeshard/tx_event_log/model.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/string/builder.h>

#include <optional>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;

constexpr ui64 MaxEventTypes = 1ull << 10;

static_assert(static_cast<ui64>(NKikimrReplicationSchemeEvents::EEventType_MAX) < MaxEventTypes);

THashMap<TString, size_t> IndexObjects(const TTxEvent& txEvent) {
    THashMap<TString, size_t> objectIndexes;
    for (size_t index = 0; index < txEvent.ObjectsSize(); ++index) {
        objectIndexes.emplace(MakeEntityId(txEvent.GetObjects(index).GetPathId()), index);
    }
    return objectIndexes;
}

std::optional<size_t> FindObjectIndex(const THashMap<TString, size_t>& objectIndexes, const TEvent& event) {
    switch (event.GetEntity().GetType()) {
        case NKikimrReplicationSchemeEvents::ENTITY_TYPE_DATABASE:
        case NKikimrReplicationSchemeEvents::ENTITY_TYPE_USER:
        case NKikimrReplicationSchemeEvents::ENTITY_TYPE_GROUP:
            return 0;
        default: {
            const auto* objectIndex = objectIndexes.FindPtr(event.GetEntity().GetId());
            return objectIndex ? std::make_optional(*objectIndex) : std::nullopt;
        }
    }
}

TError MakeNumberingError(const TTxEvent& txEvent, const TEvent& event, TStringBuf reason) {
    return {
        Ydb::StatusIds::INTERNAL_ERROR,
        TStringBuilder() << "Tx event " << txEvent.GetSeqNo() << " " << reason << " "
                         << NKikimrReplicationSchemeEvents::EEventType_Name(event.GetEventType())
                         << " of " << event.GetEntity().GetId() << " " << event.GetEntity().GetPath(),
    };
}

}

ui64 MakeEventSeqNo(
    ui64 txEventSeqNo,
    size_t objectIndex,
    NKikimrReplicationSchemeEvents::EEventType eventType)
{
    return (txEventSeqNo * NSchemeShard::MaxObjectsPerSeqNo + objectIndex) * MaxEventTypes + static_cast<ui64>(eventType);
}

ui64 GetTxEventSeqNo(ui64 eventSeqNo) {
    return eventSeqNo / MaxEventTypes / NSchemeShard::MaxObjectsPerSeqNo;
}

TNumberEventsResult NumberEvents(
    const TTxEvent& txEvent,
    TVector<TEvent> events,
    ui64 firstObjectIndex)
{
    const auto objectIndexes = IndexObjects(txEvent);
    TVector<TNumberedEvent> numbered;
    for (auto& event : events) {
        const auto objectIndex = FindObjectIndex(objectIndexes, event);
        if (!objectIndex || *objectIndex >= NSchemeShard::MaxObjectsPerSeqNo) {
            return MakeNumberingError(txEvent, event, "has no object for");
        }
        const ui64 seqNo = MakeEventSeqNo(
            txEvent.GetSeqNo(), firstObjectIndex + *objectIndex, event.GetEventType());
        numbered.push_back({seqNo, std::move(event)});
    }

    SortBy(numbered, [](const TNumberedEvent& event) { return event.SeqNo; });
    const auto repeated = AdjacentFindBy(numbered, [](const TNumberedEvent& event) { return event.SeqNo; });
    if (repeated != numbered.end()) {
        return MakeNumberingError(txEvent, repeated->Event, "has more than one");
    }
    return numbered;
}

}
