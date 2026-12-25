#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/protos/pathid.pb.h>
#include <ydb/core/tx/ddl_gateway/journal/resync_tx_event.h>
#include <ydb/core/tx/replication/scheme_events/dispatcher.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDdlGateway {

namespace {

const TInstant Now = TInstant::Seconds(1000);

NKikimrScheme::TTxEventPath MakeDatabase() {
    NKikimrScheme::TTxEventPath database;
    database.SetPath("/Root");
    return database;
}

TDdlObject MakeObject(NKikimrSchemeOp::EPathType pathType) {
    NKikimrScheme::TEvDescribeSchemeResult result;
    result.SetPath("/Root/orders");
    auto& self = *result.MutablePathDescription()->MutableSelf();
    self.SetSchemeshardId(41);
    self.SetPathId(42);
    self.SetPathType(pathType);
    self.MutableVersion()->SetGeneralVersion(7);
    if (pathType == NKikimrSchemeOp::EPathTypeTable) {
        auto& table = *result.MutablePathDescription()->MutableTable();
        table.SetName("orders");
        auto& index = *table.AddTableIndexes();
        index.SetName("by_name");
        index.SetPathOwnerId(41);
        index.SetLocalPathId(43);
        index.SetState(NKikimrSchemeOp::EIndexStateReady);
        auto& stream = *table.AddCdcStreams();
        stream.SetName("changes");
        stream.MutablePathId()->SetOwnerId(41);
        stream.MutablePathId()->SetLocalId(50);
    }
    return ParseDdlObject(result);
}

size_t CountEvents(const NKikimrScheme::TTxEvent& txEvent) {
    const auto handled = NReplication::NSchemeEvents::HandleTxEvent(txEvent);
    const auto* events = std::get_if<NReplication::NSchemeEvents::THandledTxEvent>(&handled);
    UNIT_ASSERT(events);
    return events->Events.size();
}

}

Y_UNIT_TEST_SUITE(TResyncTxEventTest) {
    Y_UNIT_TEST(ShouldDescribeTableBeforeItsStreams) {
        // given
        auto table = MakeObject(NKikimrSchemeOp::EPathTypeTable);

        // when
        const auto txEvents = MakeResyncTxEvents(std::move(table), MakeDatabase(), Now);

        // then
        UNIT_ASSERT_VALUES_EQUAL(txEvents.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(txEvents[0].ObjectsSize(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(txEvents[0].GetObjects(0).GetPath(), "/Root/orders");
        UNIT_ASSERT(txEvents[0].GetObjects(0).GetDescription().HasTable());
        UNIT_ASSERT_VALUES_EQUAL(txEvents[0].GetObjects(1).GetPath(), "/Root/orders/by_name");
        UNIT_ASSERT_VALUES_EQUAL(txEvents[1].GetObjects(0).GetPath(), "/Root/orders/changes");
        UNIT_ASSERT(txEvents[1].GetObjects(1).GetDescription().HasTable());
        UNIT_ASSERT(!txEvents[0].HasSeqNo());
        UNIT_ASSERT(!txEvents[0].HasTxId());
    }

    Y_UNIT_TEST(ShouldGiveCreatedEventsWhenTableIsHandled) {
        // given
        const auto txEvents = MakeResyncTxEvents(
            MakeObject(NKikimrSchemeOp::EPathTypeTable), MakeDatabase(), Now);

        // when
        const size_t tableEvents = CountEvents(txEvents[0]);
        const size_t streamEvents = CountEvents(txEvents[1]);

        // then
        UNIT_ASSERT_VALUES_EQUAL(tableEvents, 2u);
        UNIT_ASSERT_VALUES_EQUAL(streamEvents, 1u);
    }

    Y_UNIT_TEST(ShouldSkipObjectWhenItIsNotReplicated) {
        // given
        auto systemView = MakeObject(NKikimrSchemeOp::EPathTypeSysView);

        // when
        const auto txEvents = MakeResyncTxEvents(std::move(systemView), MakeDatabase(), Now);

        // then
        UNIT_ASSERT(txEvents.empty());
    }
}

}
