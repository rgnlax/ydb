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

    Y_UNIT_TEST(ShouldNotConfirmAnythingWhenResyncIsRequired) {
        // given
        SchemeShard->Batches.Push(MakeResyncRequired());
        SchemeShard->Batches.Push(MakeResyncRequired());

        // when
        StartReplicationSource();
        WaitForReads(3);

        // then
        UNIT_ASSERT(TopicWriter->Writes.empty());
        for (const ui64 confirmedSeqNo : SchemeShard->ConfirmedSeqNos) {
            UNIT_ASSERT_VALUES_EQUAL(confirmedSeqNo, 0u);
        }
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
