#include <ydb/core/tx/schemeshard/tx_event_log/model.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr;
using namespace NKikimr::NSchemeShard;

namespace {

NKikimrScheme::TTxEvent MakeSampleTxEvent(ui64 txId) {
    NKikimrScheme::TTxEvent event;
    event.SetTxId(txId);
    event.SetPlanStep(9100);
    event.SetCreatedAtUs(123456789);
    return event;
}

}

Y_UNIT_TEST_SUITE(TTxEventLogTest) {
    Y_UNIT_TEST(ShouldAssignMonotonicSeqNosAndAdvanceStartOnConfirm) {
        // given
        TTxEventLogSettings settings;
        settings.MaxEntries = 10;
        settings.MaxBatchSize = 2;
        TTxEventLog log;
        const auto first = log.RegisterTxEvent(MakeSampleTxEvent(101), settings);
        const auto second = log.RegisterTxEvent(MakeSampleTxEvent(102), settings);
        const auto third = log.RegisterTxEvent(MakeSampleTxEvent(103), settings);

        // when
        log.ConfirmSentUpTo(second->GetSeqNo(), 0, settings);

        // then
        UNIT_ASSERT(first.has_value());
        UNIT_ASSERT(second.has_value());
        UNIT_ASSERT(third.has_value());
        UNIT_ASSERT_VALUES_EQUAL(first->GetSeqNo(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(second->GetSeqNo(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(third->GetSeqNo(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(log.GetStartSeqNo(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(log.GetEndSeqNo(), 4u);
        UNIT_ASSERT(!log.IsOverflowed());
    }

    Y_UNIT_TEST(ShouldEnterOverflowAtLimitAndReopenCleanWindow) {
        // given
        TTxEventLogSettings settings;
        settings.MaxEntries = 2;
        TTxEventLog log;
        UNIT_ASSERT(log.RegisterTxEvent(MakeSampleTxEvent(101), settings).has_value());
        UNIT_ASSERT(log.RegisterTxEvent(MakeSampleTxEvent(102), settings).has_value());

        // when
        const auto droppedOnOverflow = log.RegisterTxEvent(MakeSampleTxEvent(103), settings);
        const ui64 resumeSeqNo = log.GetEndSeqNo();
        TTxEventLog reopened = log;
        reopened.ReopenAfterOverflow();
        const auto afterReopen = reopened.RegisterTxEvent(MakeSampleTxEvent(104), settings);

        // then
        UNIT_ASSERT(!droppedOnOverflow.has_value());
        UNIT_ASSERT(log.IsOverflowed());
        UNIT_ASSERT_VALUES_EQUAL(log.GetStartSeqNo(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(log.GetEndSeqNo(), 3u);
        UNIT_ASSERT(!reopened.IsOverflowed());
        UNIT_ASSERT(afterReopen.has_value());
        UNIT_ASSERT_VALUES_EQUAL(afterReopen->GetSeqNo(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(reopened.GetStartSeqNo(), resumeSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(reopened.GetEndSeqNo(), 4u);
        UNIT_ASSERT(reopened.HasStaleEvents());
    }

    Y_UNIT_TEST(ShouldEnterOverflowWhenUnconfirmedBytesReachLimit) {
        // given
        TTxEventLogSettings settings;
        TTxEventLog log;
        const auto first = log.RegisterTxEvent(MakeSampleTxEvent(101), settings);
        settings.MaxBytes = first->ByteSizeLong() * 2;
        const auto second = log.RegisterTxEvent(MakeSampleTxEvent(102), settings);

        // when
        const auto third = log.RegisterTxEvent(MakeSampleTxEvent(103), settings);

        // then
        UNIT_ASSERT(second.has_value());
        UNIT_ASSERT(!third.has_value());
        UNIT_ASSERT(log.IsOverflowed());
        UNIT_ASSERT(log.IsResyncRequired());
    }

    Y_UNIT_TEST(ShouldAcceptEventLargerThanByteLimitWhenLogIsEmpty) {
        // given
        TTxEventLogSettings settings;
        settings.MaxBytes = 1;
        TTxEventLog log;

        // when
        const auto first = log.RegisterTxEvent(MakeSampleTxEvent(101), settings);
        const auto second = log.RegisterTxEvent(MakeSampleTxEvent(102), settings);

        // then
        UNIT_ASSERT(first.has_value());
        UNIT_ASSERT(!second.has_value());
        UNIT_ASSERT(log.IsOverflowed());
    }

    Y_UNIT_TEST(ShouldHaveSpaceAgainWhenEventsAreConfirmed) {
        // given
        TTxEventLogSettings settings;
        TTxEventLog log;
        const auto first = log.RegisterTxEvent(MakeSampleTxEvent(101), settings);
        const ui64 eventBytes = first->ByteSizeLong();
        settings.MaxBytes = eventBytes * 2;
        UNIT_ASSERT(log.RegisterTxEvent(MakeSampleTxEvent(102), settings).has_value());

        // when
        log.ConfirmSentUpTo(first->GetSeqNo(), eventBytes, settings);

        // then
        UNIT_ASSERT(log.RegisterTxEvent(MakeSampleTxEvent(103), settings).has_value());
        UNIT_ASSERT(!log.RegisterTxEvent(MakeSampleTxEvent(104), settings).has_value());
    }

    Y_UNIT_TEST(ShouldRequireResyncWhenPreviousGenerationDidNotKeepLog) {
        // given
        TTxEventLogHeader header;
        header.EndSeqNo = 3;
        header.Generation = 5;
        TTxEventLog log(header);

        // when
        log.StartGeneration(7);

        // then
        UNIT_ASSERT(log.IsResyncRequired());
        UNIT_ASSERT_VALUES_EQUAL(log.GetStartSeqNo(), 4u);
        UNIT_ASSERT_VALUES_EQUAL(log.TakeChanges().Header->Generation, 7u);
    }

    Y_UNIT_TEST(ShouldContinueWhenPreviousGenerationKeptLog) {
        // given
        TTxEventLogHeader header;
        header.EndSeqNo = 3;
        header.Generation = 5;
        TTxEventLog log(header);

        // when
        log.StartGeneration(6);

        // then
        UNIT_ASSERT(!log.IsResyncRequired());
        UNIT_ASSERT_VALUES_EQUAL(log.GetStartSeqNo(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(log.TakeChanges().Header->Generation, 6u);
    }

    Y_UNIT_TEST(ShouldHaveNothingToSaveWhenLogHasNeverBeenUsed) {
        // given
        TTxEventLog log;

        // when
        log.StartGeneration(6);

        // then
        UNIT_ASSERT(!log.IsResyncRequired());
        UNIT_ASSERT(!log.TakeChanges().Header.has_value());
    }

    Y_UNIT_TEST(ShouldKeepEventsRegisteredAfterResyncIsStarted) {
        // given
        TTxEventLogSettings settings;
        settings.MaxEntries = 1;
        TTxEventLog log;
        UNIT_ASSERT(log.RegisterTxEvent(MakeSampleTxEvent(101), settings).has_value());
        UNIT_ASSERT(!log.RegisterTxEvent(MakeSampleTxEvent(102), settings).has_value());

        // when
        const ui64 resyncSeqNo = log.StartResync(10, 0);
        const auto next = log.RegisterTxEvent(MakeSampleTxEvent(103), settings);

        // then
        UNIT_ASSERT_VALUES_EQUAL(resyncSeqNo, 2u);
        UNIT_ASSERT(!log.IsOverflowed());
        UNIT_ASSERT(log.IsResyncRequired());
        UNIT_ASSERT(next.has_value());
        UNIT_ASSERT_VALUES_EQUAL(next->GetSeqNo(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(log.GetStartSeqNo(), 3u);
    }

    Y_UNIT_TEST(ShouldReserveSeqNosWhenResyncHasManyObjects) {
        // given
        TTxEventLog log;

        // when
        const ui64 resyncSeqNo = log.StartResync(MaxObjectsPerSeqNo * 2 + 1, 0);

        // then
        UNIT_ASSERT_VALUES_EQUAL(resyncSeqNo, 1u);
        UNIT_ASSERT_VALUES_EQUAL(log.GetStartSeqNo(), 4u);
    }

    Y_UNIT_TEST(ShouldStartResyncFromMinSeqNoWhenLogIsBehindTopic) {
        // given
        TTxEventLogSettings settings;
        TTxEventLog log;
        UNIT_ASSERT(log.RegisterTxEvent(MakeSampleTxEvent(101), settings).has_value());

        // when
        const ui64 resyncSeqNo = log.StartResync(10, 57);
        const auto next = log.RegisterTxEvent(MakeSampleTxEvent(102), settings);

        // then
        UNIT_ASSERT_VALUES_EQUAL(resyncSeqNo, 57u);
        UNIT_ASSERT_VALUES_EQUAL(next->GetSeqNo(), 58u);
    }

    Y_UNIT_TEST(ShouldMoveStartWhenOperationIsSkippedDuringResync) {
        // given
        TTxEventLog log;
        const ui64 resyncSeqNo = log.StartResync(10, 0);

        // when
        const bool skipped = log.SkipTxEvent();

        // then
        UNIT_ASSERT(skipped);
        UNIT_ASSERT_GT(log.GetStartSeqNo(), resyncSeqNo + 1);
    }

    Y_UNIT_TEST(ShouldReturnChangesOnceWhenTheyAreTaken) {
        // given
        TTxEventLogSettings settings;
        TTxEventLog log;
        UNIT_ASSERT(log.RegisterTxEvent(MakeSampleTxEvent(101), settings).has_value());

        // when
        const auto changes = log.TakeChanges();
        const auto repeated = log.TakeChanges();

        // then
        UNIT_ASSERT_VALUES_EQUAL(changes.InsertedEvents.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(changes.InsertedEvents[0].Event.GetSeqNo(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(changes.Header->EndSeqNo, 2u);
        UNIT_ASSERT(repeated.InsertedEvents.empty());
        UNIT_ASSERT(!repeated.Header.has_value());
    }

    Y_UNIT_TEST(ShouldDeleteStaleEventsInBatchesUntilNoneIsLeft) {
        // given
        TTxEventLogSettings settings;
        settings.MaxBatchSize = 2;
        TTxEventLog log;
        for (ui64 txId = 101; txId <= 105; ++txId) {
            UNIT_ASSERT(log.RegisterTxEvent(MakeSampleTxEvent(txId), settings).has_value());
        }

        // when
        log.ConfirmSentUpTo(5, 0, settings);
        const bool hasStaleAfterConfirm = log.HasStaleEvents();
        log.DeleteStaleEvents(settings.MaxBatchSize);
        const bool hasStaleAfterSecondBatch = log.HasStaleEvents();
        log.DeleteStaleEvents(settings.MaxBatchSize);

        // then
        UNIT_ASSERT(hasStaleAfterConfirm);
        UNIT_ASSERT(hasStaleAfterSecondBatch);
        UNIT_ASSERT(!log.HasStaleEvents());
        UNIT_ASSERT_VALUES_EQUAL(log.GetStartSeqNo(), 6u);
    }
}
