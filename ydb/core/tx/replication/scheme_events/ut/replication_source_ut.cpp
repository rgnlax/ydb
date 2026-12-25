#include "mocks.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/protos/base.pb.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/replication/scheme_events/replication_source/replication_source.h>

#include <google/protobuf/timestamp.pb.h>

namespace NKikimr::NReplication::NSchemeEvents {

using namespace NTesting;

namespace {

NKikimrScheme::TEvTxEventsBatch MakeBatch(const TVector<NKikimrScheme::TTxEvent>& txEvents) {
    NKikimrScheme::TEvTxEventsBatch batch;
    batch.SetStatus(NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
    for (const auto& txEvent : txEvents) {
        *batch.AddItems() = txEvent;
    }
    return batch;
}

NKikimrScheme::TEvTxEventResyncStarted MakeResyncStarted(ui64 resyncSeqNo) {
    NKikimrScheme::TEvTxEventResyncStarted started;
    started.SetStatus(NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
    started.SetResyncSeqNo(resyncSeqNo);
    started.SetNextSeqNo(resyncSeqNo + 1);
    *started.MutableDatabase() = MakeTxEvent(0, NKikimrSchemeOp::ESchemeOpMkDir).GetDatabase();
    return started;
}

NKikimrScheme::TEvResyncTxEventsBatch MakeResyncBatch(const TVector<NKikimrScheme::TTxEvent>& items, ui64 nextIndex) {
    NKikimrScheme::TEvResyncTxEventsBatch batch;
    batch.SetStatus(NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
    batch.SetNextIndex(nextIndex);
    for (const auto& item : items) {
        *batch.AddItems() = item;
    }
    return batch;
}

NKikimrScheme::TTxEventPath MakeVanished(ui64 localPathId, const TString& path) {
    NKikimrScheme::TTxEventPath vanished;
    vanished.MutablePathId()->SetOwnerId(SchemeShardId);
    vanished.MutablePathId()->SetLocalId(localPathId);
    vanished.SetPath(path);
    return vanished;
}

NKikimrScheme::TEvTxEventsBatch MakeResyncRequired() {
    NKikimrScheme::TEvTxEventsBatch batch;
    batch.SetStatus(NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    return batch;
}

class TReplicationSourceFixture : public NUnitTest::TBaseFixture {
public:
    void SetUp(NUnitTest::TTestContext&) override {
        Runtime.Initialize(TAppPrepare().Unwrap());
        Runtime.GetAppData().Icb->CreateConfigControls(true);
        Runtime.SetScheduledEventFilter([](auto&&, auto&&, auto&&, auto&&) {
            return false;
        });
    }

    TActorId StartReplicationSource() {
        return Runtime.Register(CreateReplicationSource(SchemeShardId, DatabasePath, {
            .SchemeShard = SchemeShard,
            .TopicWriter = TopicWriter,
        }));
    }

    void StopReplicationSource(TActorId replicationSource) {
        Runtime.Send(new IEventHandle(replicationSource, TActorId(), new NActors::TEvents::TEvPoison()));
        Runtime.SimulateSleep(TDuration::Seconds(2));
    }

    i64 GetNotSupportedChanges() {
        return GetServiceCounters(Runtime.GetAppData().Counters, "replication")
            ->GetSubgroup("subsystem", "scheme_events")
            ->GetCounter("NotSupportedChanges", true)
            ->Val();
    }

    auto& GetSettings() {
        return Runtime.GetAppData().Icb->ReplicationControls.SchemeEvents;
    }

    void PushSuccessfulWrites(size_t count) {
        for (size_t index = 0; index < count; ++index) {
            TopicWriter->Results.Push(TOk{});
        }
    }

    void WaitForReads(size_t count) {
        Runtime.WaitFor("journal reads", [&] {
            return SchemeShard->ConfirmedSeqNos.size() >= count;
        });
    }

    void WaitForWrites(size_t count) {
        Runtime.WaitFor("topic writes", [&] {
            return TopicWriter->Writes.size() >= count;
        });
    }

    TTestBasicRuntime Runtime;
    const std::shared_ptr<TSchemeShardClientMock> SchemeShard = std::make_shared<TSchemeShardClientMock>();
    const std::shared_ptr<TTopicWriterMock> TopicWriter = std::make_shared<TTopicWriterMock>();
};

}

Y_UNIT_TEST_SUITE_F(TReplicationSourceTest, TReplicationSourceFixture) {
    Y_UNIT_TEST(ShouldPublishEventWithHeaderAndConfirmItWithNextRead) {
        // given
        SchemeShard->Batches.Push(MakeBatch({MakeDropPoolTxEvent(7)}));
        TopicWriter->Results.Push(TOk{});

        // when
        StartReplicationSource();
        WaitForReads(2);

        // then
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(
            TopicWriter->Writes[0].SeqNo, MakeEventSeqNo(7, 0, NKikimrReplicationSchemeEvents::RESOURCE_POOL_DROPPED));
        const auto& event = TopicWriter->Writes[0].Event;
        UNIT_ASSERT(event.HasResourcePoolDropped());
        UNIT_ASSERT_VALUES_EQUAL(event.GetEventId().GetProducerId(), SchemeShardId);
        UNIT_ASSERT_VALUES_EQUAL(event.GetEventId().GetSeqNo(), TopicWriter->Writes[0].SeqNo);
        UNIT_ASSERT_VALUES_EQUAL(event.GetCreatedTs().seconds(), 1);
        UNIT_ASSERT_VALUES_EQUAL(event.GetCreatedTs().nanos(), 500000000);
        UNIT_ASSERT_VALUES_EQUAL(event.GetCreatedVersion().GetTxId(), 560u);
        UNIT_ASSERT_VALUES_EQUAL(event.GetCreatedVersion().GetStep(), 9100u);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[0], 0u);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 7u);
    }

    Y_UNIT_TEST(ShouldPublishEveryEventWithOwnSeqNoWhenTxEventHasSeveral) {
        // given
        SchemeShard->Batches.Push(MakeBatch({MakeCreateIndexedTableTxEvent(7)}));
        TopicWriter->Results.Push(TOk{});
        TopicWriter->Results.Push(TOk{});

        // when
        StartReplicationSource();
        WaitForReads(2);

        // then
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(
            TopicWriter->Writes[0].SeqNo, MakeEventSeqNo(7, 0, NKikimrReplicationSchemeEvents::TABLE_CREATED));
        UNIT_ASSERT(TopicWriter->Writes[0].Event.HasTableCreated());
        UNIT_ASSERT_VALUES_EQUAL(
            TopicWriter->Writes[1].SeqNo, MakeEventSeqNo(7, 1, NKikimrReplicationSchemeEvents::INDEX_CREATED));
        UNIT_ASSERT(TopicWriter->Writes[1].Event.HasIndexCreated());
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 7u);
    }

    Y_UNIT_TEST(ShouldNotConfirmTxEventAndRepeatSameSeqNosWhenRestartedBetweenItsEvents) {
        // given
        const auto batch = MakeBatch({MakeCreateIndexedTableTxEvent(7)});
        SchemeShard->Batches.Push(batch);
        TopicWriter->Results.Push(TOk{});
        const auto replicationSource = StartReplicationSource();
        WaitForWrites(2);

        // when
        StopReplicationSource(replicationSource);
        SchemeShard->Batches.Push(batch);
        TopicWriter->Results.Push(TOk{});
        TopicWriter->Results.Push(TOk{});
        StartReplicationSource();
        WaitForReads(3);

        // then
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes.size(), 4u);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes[2].SeqNo, TopicWriter->Writes[0].SeqNo);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes[3].SeqNo, TopicWriter->Writes[1].SeqNo);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 0u);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[2], 7u);
    }

    Y_UNIT_TEST(ShouldConfirmWithoutPublishingWhenOperationIsSkipped) {
        // given
        SchemeShard->Batches.Push(MakeBatch({
            MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpCreateIndexBuild),
            MakeTxEvent(8, NKikimrSchemeOp::ESchemeOpCancelIndexBuild),
        }));

        // when
        StartReplicationSource();
        WaitForReads(2);

        // then
        UNIT_ASSERT(TopicWriter->Writes.empty());
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 8u);
        UNIT_ASSERT_VALUES_EQUAL(GetNotSupportedChanges(), 0);
    }

    Y_UNIT_TEST(ShouldCountAndConfirmWhenOperationIsNotSupported) {
        // given
        SchemeShard->Batches.Push(MakeBatch({MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpCreateColumnTable)}));

        // when
        StartReplicationSource();
        WaitForReads(2);

        // then
        UNIT_ASSERT(TopicWriter->Writes.empty());
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 7u);
        UNIT_ASSERT_VALUES_EQUAL(GetNotSupportedChanges(), 1);
    }

    Y_UNIT_TEST(ShouldCountAndConfirmWhenTxEventBelongsToAnotherDatabase) {
        // given
        auto foreign = MakeDropPoolTxEvent(7);
        foreign.MutableDatabase()->SetPath("/Root/another");
        SchemeShard->Batches.Push(MakeBatch({foreign}));

        // when
        StartReplicationSource();
        WaitForReads(2);

        // then
        UNIT_ASSERT(TopicWriter->Writes.empty());
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 7u);
        UNIT_ASSERT_VALUES_EQUAL(GetNotSupportedChanges(), 1);
    }

    Y_UNIT_TEST(ShouldStopWhenOperationTypeIsUnknown) {
        // given
        auto unknown = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpCreateColumnTable);
        unknown.SetOperationType(100500);
        SchemeShard->Batches.Push(MakeBatch({unknown, MakeDropPoolTxEvent(8)}));

        // when
        StartReplicationSource();
        Runtime.SimulateSleep(TDuration::Minutes(5));

        // then
        UNIT_ASSERT(TopicWriter->Writes.empty());
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos.size(), 1u);
    }

    Y_UNIT_TEST(ShouldRepeatPublicationWhenTopicFails) {
        // given
        SchemeShard->Batches.Push(MakeBatch({MakeAlterPoolTxEvent(7, "2")}));
        TopicWriter->Results.Push(MakeUnavailable());
        TopicWriter->Results.Push(TOk{});

        // when
        StartReplicationSource();
        WaitForReads(2);

        // then
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(
            TopicWriter->Writes[0].SeqNo, MakeEventSeqNo(7, 0, NKikimrReplicationSchemeEvents::RESOURCE_POOL_ALTERED));
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes[1].SeqNo, TopicWriter->Writes[0].SeqNo);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 7u);
    }

    Y_UNIT_TEST(ShouldPublishAllObjectsBetweenMarkersWhenResyncIsRequired) {
        // given
        SchemeShard->Batches.Push(MakeResyncRequired());
        SchemeShard->StartedResyncs.Push(MakeResyncStarted(9));
        auto first = MakeResyncBatch({MakeCreateIndexedTableTxEvent(0)}, 1);
        *first.AddVanished() = MakeVanished(90, "/Root/vanished");
        SchemeShard->ResyncBatches.Push(first);
        auto last = MakeResyncBatch({MakeCreatePoolTxEvent(0)}, 2);
        last.SetFinished(true);
        SchemeShard->ResyncBatches.Push(last);
        PushSuccessfulWrites(5);

        // when
        StartReplicationSource();
        WaitForReads(2);

        // then
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes.size(), 5u);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes[0].Event.GetResyncStarted().GetResyncId(), 9u);
        UNIT_ASSERT(TopicWriter->Writes[1].Event.HasTableUpserted());
        UNIT_ASSERT(TopicWriter->Writes[2].Event.HasIndexUpserted());
        UNIT_ASSERT(TopicWriter->Writes[3].Event.HasResourcePoolUpserted());
        const auto& finished = TopicWriter->Writes[4].Event.GetResyncFinished();
        UNIT_ASSERT_VALUES_EQUAL(finished.GetResyncId(), 9u);
        UNIT_ASSERT_VALUES_EQUAL(finished.GetUpsertedCount(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(finished.VanishedSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(finished.GetVanished(0).GetId(), "41:90");
        for (size_t index = 1; index < TopicWriter->Writes.size(); ++index) {
            UNIT_ASSERT_LT(TopicWriter->Writes[index - 1].SeqNo, TopicWriter->Writes[index].SeqNo);
        }
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ResyncReads[1].second, 1u);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 9u);
        UNIT_ASSERT(!SchemeShard->ResyncCompletedFlags[0]);
        UNIT_ASSERT(SchemeShard->ResyncCompletedFlags[1]);
    }

    Y_UNIT_TEST(ShouldPublishAllObjectsWithGreaterSeqNosWhenLogIsBehindTopic) {
        // given
        TopicWriter->LastSeqNo = MakeEventSeqNo(56, 3, NKikimrReplicationSchemeEvents::TABLE_DROPPED);
        auto stale = MakeBatch({MakeDropPoolTxEvent(7)});
        stale.SetEndSeqNo(8);
        SchemeShard->Batches.Push(stale);
        SchemeShard->StartedResyncs.Push(MakeResyncStarted(57));
        auto batch = MakeResyncBatch({MakeCreatePoolTxEvent(0)}, 1);
        batch.SetFinished(true);
        SchemeShard->ResyncBatches.Push(batch);
        PushSuccessfulWrites(3);

        // when
        StartReplicationSource();
        WaitForReads(2);

        // then
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->MinSeqNos.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->MinSeqNos[0], 57u);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes.size(), 3u);
        UNIT_ASSERT(TopicWriter->Writes[0].Event.HasResyncStarted());
        UNIT_ASSERT_GT(TopicWriter->Writes[0].SeqNo, TopicWriter->LastSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 57u);
    }

    Y_UNIT_TEST(ShouldPublishAllObjectsWhenNewRecordsReuseSeqNosOfTopic) {
        // given
        TopicWriter->LastSeqNo = MakeEventSeqNo(100, 0, NKikimrReplicationSchemeEvents::RESOURCE_POOL_DROPPED);
        auto repeated = MakeBatch({MakeDropPoolTxEvent(89)});
        repeated.SetEndSeqNo(102);
        auto reused = MakeDropPoolTxEvent(100);
        reused.SetCreatedAtUs((TopicWriter->LastWrittenAt + TDuration::Minutes(5)).MicroSeconds());
        auto next = MakeDropPoolTxEvent(101);
        next.SetCreatedAtUs(reused.GetCreatedAtUs());
        auto changed = MakeBatch({reused, next});
        changed.SetEndSeqNo(102);
        SchemeShard->Batches.Push(repeated);
        SchemeShard->Batches.Push(changed);
        SchemeShard->StartedResyncs.Push(MakeResyncStarted(102));
        auto objects = MakeResyncBatch({MakeCreatePoolTxEvent(0)}, 1);
        objects.SetFinished(true);
        SchemeShard->ResyncBatches.Push(objects);
        PushSuccessfulWrites(4);

        // when
        StartReplicationSource();
        WaitForReads(3);

        // then
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->MinSeqNos.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->MinSeqNos[0], 101u);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes.size(), 4u);
        UNIT_ASSERT(TopicWriter->Writes[0].Event.HasResourcePoolDropped());
        UNIT_ASSERT(TopicWriter->Writes[1].Event.HasResyncStarted());
        UNIT_ASSERT(TopicWriter->Writes[2].Event.HasResourcePoolUpserted());
        UNIT_ASSERT(TopicWriter->Writes[3].Event.HasResyncFinished());
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[2], 102u);
    }

    Y_UNIT_TEST(ShouldContinueWhenTopicHasEventsOfUnconfirmedRecords) {
        // given
        TopicWriter->LastSeqNo = MakeEventSeqNo(7, 0, NKikimrReplicationSchemeEvents::RESOURCE_POOL_DROPPED);
        auto txEvent = MakeDropPoolTxEvent(7);
        txEvent.SetCreatedAtUs((TopicWriter->LastWrittenAt + TDuration::MilliSeconds(500)).MicroSeconds());
        auto batch = MakeBatch({txEvent});
        batch.SetEndSeqNo(8);
        SchemeShard->Batches.Push(batch);
        PushSuccessfulWrites(1);

        // when
        StartReplicationSource();
        WaitForReads(2);

        // then
        UNIT_ASSERT(SchemeShard->MinSeqNos.empty());
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 7u);
    }

    Y_UNIT_TEST(ShouldPublishTableBeforeItsDefaultsWhenResyncIsRequired) {
        // given
        SchemeShard->Batches.Push(MakeResyncRequired());
        SchemeShard->StartedResyncs.Push(MakeResyncStarted(9));
        auto table = MakeCreateIndexedTableTxEvent(0);
        table.MutableObjects(0)->MutableDescription()->MutableTable()->MutableColumns(1)->MutableDefaultFromLiteral();
        auto batch = MakeResyncBatch({table}, 1);
        batch.SetFinished(true);
        SchemeShard->ResyncBatches.Push(batch);
        PushSuccessfulWrites(5);

        // when
        StartReplicationSource();
        WaitForReads(2);

        // then
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes.size(), 5u);
        UNIT_ASSERT(TopicWriter->Writes[1].Event.HasTableUpserted());
        UNIT_ASSERT(TopicWriter->Writes[2].Event.HasColumnConstraintsChanged());
        UNIT_ASSERT_LT(TopicWriter->Writes[1].SeqNo, TopicWriter->Writes[2].SeqNo);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes[4].Event.GetResyncFinished().GetUpsertedCount(), 2u);
    }

    Y_UNIT_TEST(ShouldStartNewResyncWithGreaterSeqNosWhenPreviousOneIsLost) {
        // given
        SchemeShard->Batches.Push(MakeResyncRequired());
        SchemeShard->Batches.Push(MakeResyncRequired());
        SchemeShard->StartedResyncs.Push(MakeResyncStarted(9));
        SchemeShard->StartedResyncs.Push(MakeResyncStarted(10));
        NKikimrScheme::TEvResyncTxEventsBatch lost;
        lost.SetStatus(NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        SchemeShard->ResyncBatches.Push(lost);
        auto last = MakeResyncBatch({MakeCreatePoolTxEvent(0)}, 1);
        last.SetFinished(true);
        SchemeShard->ResyncBatches.Push(last);
        PushSuccessfulWrites(4);

        // when
        StartReplicationSource();
        WaitForReads(3);

        // then
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes.size(), 4u);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes[0].Event.GetResyncStarted().GetResyncId(), 9u);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes[1].Event.GetResyncStarted().GetResyncId(), 10u);
        UNIT_ASSERT_LT(TopicWriter->Writes[0].SeqNo, TopicWriter->Writes[1].SeqNo);
        UNIT_ASSERT(TopicWriter->Writes[3].Event.HasResyncFinished());
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 0u);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[2], 10u);
    }

    Y_UNIT_TEST(ShouldNotReadWhenDisabled) {
        // given
        TControlBoard::SetValue(0, GetSettings().Enabled);

        // when
        StartReplicationSource();
        Runtime.SimulateSleep(TDuration::Seconds(10));

        // then
        UNIT_ASSERT(SchemeShard->ConfirmedSeqNos.empty());
    }

    Y_UNIT_TEST(ShouldNotHandleReadEventsWhenDisabledAfterReading) {
        // given
        SchemeShard->Batches.Push(MakeBatch({MakeAlterPoolTxEvent(7, "2"), MakeDropPoolTxEvent(8)}));
        StartReplicationSource();
        WaitForWrites(1);
        TControlBoard::SetValue(0, GetSettings().Enabled);

        // when
        TopicWriter->Results.Push(TOk{});
        TopicWriter->Results.Push(TOk{});
        Runtime.SimulateSleep(TDuration::Seconds(30));

        // then
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos.size(), 1u);
    }

    Y_UNIT_TEST(ShouldStartReadingWhenEnabledAtRuntime) {
        // given
        TControlBoard::SetValue(0, GetSettings().Enabled);
        SchemeShard->Batches.Push(MakeBatch({MakeDropPoolTxEvent(7)}));
        TopicWriter->Results.Push(TOk{});
        StartReplicationSource();
        Runtime.SimulateSleep(TDuration::Seconds(10));

        // when
        TControlBoard::SetValue(1, GetSettings().Enabled);
        WaitForWrites(1);

        // then
        UNIT_ASSERT_VALUES_EQUAL(
            TopicWriter->Writes[0].SeqNo, MakeEventSeqNo(7, 0, NKikimrReplicationSchemeEvents::RESOURCE_POOL_DROPPED));
    }
}

}
