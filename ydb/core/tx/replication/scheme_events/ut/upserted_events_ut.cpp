#include "mocks.h"

#include <ydb/core/tx/replication/scheme_events/replication_source/upserted_events.h>

#include <google/protobuf/descriptor.h>

namespace NKikimr::NReplication::NSchemeEvents {

using namespace NTesting;

Y_UNIT_TEST_SUITE(TUpsertedEventsTest) {
    Y_UNIT_TEST(ShouldKeepPayloadWhenCreatedBecomesUpserted) {
        // given
        auto event = HandleSuccessfully(MakeCreatePoolTxEvent(7)).Events[0];

        // when
        const bool converted = ConvertCreatedToUpserted(event);

        // then
        UNIT_ASSERT(converted);
        UNIT_ASSERT(event.GetEventType() == NKikimrReplicationSchemeEvents::RESOURCE_POOL_UPSERTED);
        UNIT_ASSERT(!event.HasResourcePoolCreated());
        UNIT_ASSERT_VALUES_EQUAL(event.GetResourcePoolUpserted().GetName(), "pool27");
    }

    Y_UNIT_TEST(ShouldNotChangeEventWithoutUpsertedPair) {
        // given
        NKikimrReplicationSchemeEvents::TEvent event;
        event.SetEventType(NKikimrReplicationSchemeEvents::COLUMN_CONSTRAINTS_CHANGED);
        event.MutableColumnConstraintsChanged()->SetName("orders");

        // when
        const bool converted = ConvertCreatedToUpserted(event);

        // then
        UNIT_ASSERT(!converted);
        UNIT_ASSERT_VALUES_EQUAL(event.GetColumnConstraintsChanged().GetName(), "orders");
    }

    Y_UNIT_TEST(ShouldHaveUpsertedPairForEveryCreatedEvent) {
        // given
        const auto* types = NKikimrReplicationSchemeEvents::EEventType_descriptor();
        const auto* fields = NKikimrReplicationSchemeEvents::TEvent::descriptor();

        // when
        size_t pairs = 0;
        for (int index = 0; index < types->value_count(); ++index) {
            const TString name = types->value(index)->name();
            if (!name.EndsWith("_CREATED")) {
                continue;
            }
            const int number = types->value(index)->number();
            const auto* upserted = types->FindValueByNumber(number + 200);
            UNIT_ASSERT_C(upserted, name);
            UNIT_ASSERT_VALUES_EQUAL(
                TString(upserted->name()), name.substr(0, name.size() - 8) + "_UPSERTED");
            UNIT_ASSERT_C(fields->FindFieldByNumber(number)->message_type()
                == fields->FindFieldByNumber(number + 200)->message_type(), name);
            ++pairs;
        }

        // then
        UNIT_ASSERT_VALUES_EQUAL(pairs, 15u);
    }
}

}
