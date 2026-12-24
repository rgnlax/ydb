#include <ydb/core/tx/ddl_gateway/journal/ddl_queue.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDdlGateway {

Y_UNIT_TEST_SUITE(TDdlQueueTest) {
    Y_UNIT_TEST(ShouldStartDdlsOfDifferentObjectsTogether) {
        // given
        TDdlQueue queue;

        // when
        const bool firstReady = queue.Enqueue(560, {"/Root/pool27"});
        const bool secondReady = queue.Enqueue(561, {"/Root/pool28"});

        // then
        UNIT_ASSERT(firstReady);
        UNIT_ASSERT(secondReady);
    }

    Y_UNIT_TEST(ShouldHoldNextDdlUntilPreviousDdlOfSameObjectIsReleased) {
        // given
        TDdlQueue queue;
        queue.Enqueue(560, {"/Root/pool27"});
        UNIT_ASSERT(!queue.Enqueue(561, {"/Root/pool27"}));
        UNIT_ASSERT(!queue.Enqueue(562, {"/Root/pool27"}));

        // when
        const auto afterFirst = queue.Release(560);
        const auto afterSecond = queue.Release(561);

        // then
        UNIT_ASSERT_VALUES_EQUAL(afterFirst, TVector<ui64>{561});
        UNIT_ASSERT_VALUES_EQUAL(afterSecond, TVector<ui64>{562});
    }

    Y_UNIT_TEST(ShouldStartDdlOfTwoObjectsWhenBothAreReleased) {
        // given
        TDdlQueue queue;
        queue.Enqueue(560, {"/Root/pool27"});
        queue.Enqueue(561, {"/Root/pool28"});
        UNIT_ASSERT(!queue.Enqueue(562, {"/Root/pool28", "/Root/pool27"}));

        // when
        const auto afterFirst = queue.Release(560);
        const auto afterSecond = queue.Release(561);

        // then
        UNIT_ASSERT_VALUES_EQUAL(afterFirst, TVector<ui64>{});
        UNIT_ASSERT_VALUES_EQUAL(afterSecond, TVector<ui64>{562});
    }

    Y_UNIT_TEST(ShouldStartNextDdlWhenWaitingDdlIsCancelled) {
        // given
        TDdlQueue queue;
        queue.Enqueue(560, {"/Root/pool27"});
        queue.Enqueue(561, {"/Root/pool27", "/Root/pool28"});
        UNIT_ASSERT(!queue.Enqueue(562, {"/Root/pool28"}));

        // when
        const auto started = queue.Cancel(561);

        // then
        UNIT_ASSERT_VALUES_EQUAL(started, TVector<ui64>{562});
        UNIT_ASSERT(!queue.Contains(561));
        UNIT_ASSERT(queue.Contains(560));
    }

    Y_UNIT_TEST(ShouldStartDdlWithoutObjectsAtOnce) {
        // given
        TDdlQueue queue;
        queue.Enqueue(560, {"/Root/pool27"});

        // when
        const bool ready = queue.Enqueue(561, {});

        // then
        UNIT_ASSERT(ready);
        UNIT_ASSERT_VALUES_EQUAL(queue.Release(561), TVector<ui64>{});
        UNIT_ASSERT(!queue.Contains(561));
        UNIT_ASSERT(queue.Contains(560));
    }

    Y_UNIT_TEST(ShouldQueueObjectOnceWhenDdlRepeatsItsPath) {
        // given
        TDdlQueue queue;
        UNIT_ASSERT(queue.Enqueue(560, {"/Root/pool27", "/Root/pool27"}));

        // when
        queue.Release(560);

        // then
        UNIT_ASSERT(queue.Enqueue(561, {"/Root/pool27"}));
    }
}

}
