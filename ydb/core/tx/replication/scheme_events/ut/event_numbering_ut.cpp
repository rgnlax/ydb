#include "mocks.h"

#include <ydb/core/tx/replication/scheme_events/dispatcher.h>

namespace NKikimr::NReplication::NSchemeEvents {

using namespace NTesting;

namespace {

TVector<NKikimrReplicationSchemeEvents::TEvent> MakeEvents(const NKikimrScheme::TTxEvent& txEvent) {
    auto result = HandleTxEvent(txEvent);
    UNIT_ASSERT(std::holds_alternative<THandledTxEvent>(result));
    return std::get<THandledTxEvent>(std::move(result)).Events;
}

TVector<ui64> GetSeqNos(const TNumberEventsResult& result) {
    UNIT_ASSERT(std::holds_alternative<TVector<TNumberedEvent>>(result));
    TVector<ui64> seqNos;
    for (const auto& event : std::get<TVector<TNumberedEvent>>(result)) {
        seqNos.push_back(event.SeqNo);
    }
    return seqNos;
}

}

Y_UNIT_TEST_SUITE(TSchemeEventNumberingTest) {
    Y_UNIT_TEST(ShouldKeepSeqNosWhenHandlerReturnsEventsInAnotherOrder) {
        // given
        const auto txEvent = MakeCreateIndexedTableTxEvent(7);
        const auto events = MakeEvents(txEvent);
        const TVector<NKikimrReplicationSchemeEvents::TEvent> reversed(events.rbegin(), events.rend());

        // when
        const auto seqNos = GetSeqNos(NumberEvents(txEvent, events));
        const auto reversedSeqNos = GetSeqNos(NumberEvents(txEvent, reversed));

        // then
        UNIT_ASSERT_VALUES_EQUAL(seqNos.size(), 2u);
        UNIT_ASSERT_LT(seqNos[0], seqNos[1]);
        UNIT_ASSERT_EQUAL(seqNos, reversedSeqNos);
    }

    Y_UNIT_TEST(ShouldKeepSeqNoWhenAnotherEventAppears) {
        // given
        const auto txEvent = MakeCreateIndexedTableTxEvent(7);
        const auto events = MakeEvents(txEvent);

        // when
        const auto seqNos = GetSeqNos(NumberEvents(txEvent, events));
        const auto seqNosWithoutTable = GetSeqNos(NumberEvents(txEvent, {events[1]}));

        // then
        UNIT_ASSERT_VALUES_EQUAL(seqNosWithoutTable.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(seqNosWithoutTable[0], seqNos[1]);
    }

    Y_UNIT_TEST(ShouldPlaceNextTxEventAfterAllEventsOfPrevious) {
        // given
        const auto lastType = NKikimrReplicationSchemeEvents::EEventType_MAX;

        // when
        const ui64 last = MakeEventSeqNo(7, (1ull << 18) - 1, lastType);
        const ui64 next = MakeEventSeqNo(8, 0, NKikimrReplicationSchemeEvents::EVENT_TYPE_UNSPECIFIED);

        // then
        UNIT_ASSERT_LT(last, next);
    }

    Y_UNIT_TEST(ShouldFailWhenEventHasNoObject) {
        // given
        const auto txEvent = MakeCreateIndexedTableTxEvent(7);
        auto events = MakeEvents(txEvent);
        events[0].MutableEntity()->SetId("41:100500");

        // when
        const auto result = NumberEvents(txEvent, events);

        // then
        UNIT_ASSERT(std::holds_alternative<TError>(result));
    }

    Y_UNIT_TEST(ShouldFailWhenObjectHasTwoEventsOfOneType) {
        // given
        const auto txEvent = MakeCreateIndexedTableTxEvent(7);
        const auto events = MakeEvents(txEvent);

        // when
        const auto result = NumberEvents(txEvent, {events[0], events[0]});

        // then
        UNIT_ASSERT(std::holds_alternative<TError>(result));
    }
}

}
