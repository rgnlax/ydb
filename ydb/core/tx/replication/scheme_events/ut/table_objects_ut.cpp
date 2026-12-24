#include "mocks.h"

#include <ydb/core/protos/pqconfig.pb.h>

namespace NKikimr::NReplication::NSchemeEvents {

using namespace NTesting;

namespace {

using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

const TString StreamPath = TablePath + "/changes";
const TString TopicPath = "/Root/inbox";

TTxEventObject& AddTable(TTxEvent& txEvent, NSchemeShard::ETxType txType) {
    return AddObject(txEvent, 42, TablePath, NKikimrSchemeOp::EPathTypeTable, txType);
}

TTxEventObject& AddStream(TTxEvent& txEvent, NSchemeShard::ETxType txType) {
    auto& stream = AddObject(txEvent, 50, StreamPath, NKikimrSchemeOp::EPathTypeCdcStream, txType);
    stream.SetParentPathType(NKikimrSchemeOp::EPathTypeTable);
    return stream;
}

TTxEventObject& AddIndex(TTxEvent& txEvent, ui64 localPathId, const TString& name, NSchemeShard::ETxType txType) {
    auto& index = AddObject(
        txEvent, localPathId, TablePath + "/" + name, NKikimrSchemeOp::EPathTypeTableIndex, txType);
    index.SetParentPathType(NKikimrSchemeOp::EPathTypeTable);
    index.SetIndexType(NKikimrSchemeOp::EIndexTypeGlobalAsync);
    return index;
}

TTxEvent MakeCreateChangefeedTxEvent() {
    auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpCreateCdcStream);
    AddStream(txEvent, NSchemeShard::TxCreateCdcStream);
    auto& description = *AddTable(txEvent, NSchemeShard::TxCreateCdcStreamAtTableWithInitialScan)
        .MutableDescription()->MutableTable()->AddCdcStreams();
    description.SetName("changes");
    description.SetMode(NKikimrSchemeOp::ECdcStreamModeUpdate);
    description.SetFormat(NKikimrSchemeOp::ECdcStreamFormatJson);
    description.SetState(NKikimrSchemeOp::ECdcStreamStateScan);
    description.SetVirtualTimestamps(true);
    return txEvent;
}

TTxEvent MakeTopicTxEvent(NKikimrSchemeOp::EOperationType operationType, NSchemeShard::ETxType txType) {
    auto txEvent = MakeTxEvent(7, operationType);
    auto& topic = *AddObject(txEvent, 70, TopicPath, NKikimrSchemeOp::EPathTypePersQueueGroup, txType)
        .MutableDescription()->MutablePersQueueGroup();
    topic.SetTotalGroupCount(3);
    topic.SetPartitionPerTablet(1);
    auto& config = *topic.MutablePQTabletConfig();
    config.SetRequireAuthWrite(true);
    config.MutablePartitionConfig()->SetLifetimeSeconds(3600);
    config.AddConsumers()->SetName("reader");
    return txEvent;
}

}

Y_UNIT_TEST_SUITE(TTableObjectEventsTest) {
    Y_UNIT_TEST(ShouldPublishDefinitionWhenChangefeedIsCreated) {
        // given
        const auto txEvent = MakeCreateChangefeedTxEvent();

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
        const auto& created = handled.Events[0].GetChangefeedCreated();
        UNIT_ASSERT_VALUES_EQUAL(created.GetName(), "changes");
        UNIT_ASSERT_VALUES_EQUAL(created.GetTable().GetId(), "41:42");
        UNIT_ASSERT(created.GetDefinition().GetMode() == NKikimrSchemeOp::ECdcStreamModeUpdate);
        UNIT_ASSERT(created.GetDefinition().GetVirtualTimestamps());
        UNIT_ASSERT(created.GetDefinition().GetInitialScan());
        UNIT_ASSERT(created.GetDefinition().GetEnabled());
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenChangefeedBelongsToReplication) {
        // given
        auto created = MakeCreateChangefeedTxEvent();
        created.MutableObjects(0)->SetIsServiceStream(true);
        auto dropped = MakeTxEvent(8, NKikimrSchemeOp::ESchemeOpDropCdcStream);
        AddStream(dropped, NSchemeShard::TxDropCdcStream).SetIsServiceStream(true);

        // when
        const auto createdHandled = HandleSuccessfully(created);
        const auto droppedHandled = HandleSuccessfully(dropped);

        // then
        UNIT_ASSERT(createdHandled.Events.empty());
        UNIT_ASSERT(droppedHandled.Events.empty());
    }

    Y_UNIT_TEST(ShouldReportNotSupportedWhenChangefeedOfIndexTableIsCreatedAndDropped) {
        // given
        auto created = MakeCreateChangefeedTxEvent();
        created.MutableObjects(1)->SetParentPathType(NKikimrSchemeOp::EPathTypeTableIndex);
        created.MutableObjects(1)->ClearDescription();
        auto dropped = MakeTxEvent(8, NKikimrSchemeOp::ESchemeOpDropCdcStream);
        AddTable(dropped, NSchemeShard::TxDropCdcStreamAtTable)
            .SetParentPathType(NKikimrSchemeOp::EPathTypeTableIndex);
        AddStream(dropped, NSchemeShard::TxDropCdcStream);

        // when
        const auto createdHandled = HandleSuccessfully(created);
        const auto droppedHandled = HandleSuccessfully(dropped);

        // then
        UNIT_ASSERT(createdHandled.Events.empty());
        UNIT_ASSERT_VALUES_EQUAL(createdHandled.NotSupportedChanges.size(), 1u);
        UNIT_ASSERT(droppedHandled.Events.empty());
        UNIT_ASSERT_VALUES_EQUAL(droppedHandled.NotSupportedChanges.size(), 1u);
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenChangefeedIsCreatedOnReplica) {
        // given
        auto txEvent = MakeCreateChangefeedTxEvent();
        txEvent.MutableObjects(1)->SetIsServiceTable(true);
        txEvent.MutableObjects(1)->ClearDescription();
        AddObject(
            txEvent, 51, StreamPath + "/streamImpl", NKikimrSchemeOp::EPathTypePersQueueGroup,
            NSchemeShard::TxCreatePQGroup).SetParentPathType(NKikimrSchemeOp::EPathTypeCdcStream);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
    }

    Y_UNIT_TEST(ShouldReportNotSupportedWhenIndexOfColumnTableIsRenamed) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpMoveIndex);
        AddObject(txEvent, 42, TablePath, NKikimrSchemeOp::EPathTypeColumnTable, NSchemeShard::TxAlterColumnTable);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT_VALUES_EQUAL(handled.NotSupportedChanges.size(), 1u);
    }

    Y_UNIT_TEST(ShouldPublishOnlyDisablingWhenChangefeedIsAltered) {
        // given
        auto disabled = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpAlterCdcStream);
        AddStream(disabled, NSchemeShard::TxAlterCdcStream);
        auto ready = disabled;
        disabled.MutableModifyScheme()->MutableAlterCdcStream()->MutableDisable();
        ready.MutableModifyScheme()->MutableAlterCdcStream()->MutableGetReady();

        // when
        const auto disabledHandled = HandleSuccessfully(disabled);
        const auto readyHandled = HandleSuccessfully(ready);

        // then
        UNIT_ASSERT_VALUES_EQUAL(disabledHandled.Events.size(), 1u);
        UNIT_ASSERT(disabledHandled.Events[0].GetChangefeedAltered().GetChanges().HasEnabled());
        UNIT_ASSERT(!disabledHandled.Events[0].GetChangefeedAltered().GetChanges().GetEnabled());
        UNIT_ASSERT(readyHandled.Events.empty());
    }

    Y_UNIT_TEST(ShouldPublishNameAndTableWhenChangefeedIsDropped) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpDropCdcStream);
        AddTable(txEvent, NSchemeShard::TxDropCdcStreamAtTable);
        AddStream(txEvent, NSchemeShard::TxDropCdcStream);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[0].GetChangefeedDropped().GetName(), "changes");
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[0].GetChangefeedDropped().GetTable().GetPath(), TablePath);
    }

    Y_UNIT_TEST(ShouldPublishSettingsWithoutServiceConsumersWhenTopicIsCreated) {
        // given
        auto txEvent = MakeTopicTxEvent(NKikimrSchemeOp::ESchemeOpCreatePersQueueGroup, NSchemeShard::TxCreatePQGroup);
        auto& service = *txEvent.MutableObjects(0)->MutableDescription()->MutablePersQueueGroup()
            ->MutablePQTabletConfig()->AddConsumers();
        service.SetName("replication");
        service.SetType(NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
        const auto& definition = handled.Events[0].GetTopicCreated().GetDefinition();
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[0].GetTopicCreated().GetName(), "inbox");
        UNIT_ASSERT_VALUES_EQUAL(definition.GetPartitions(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(definition.GetLifetimeSeconds(), 3600);
        UNIT_ASSERT(definition.GetRequireAuthWrite());
        UNIT_ASSERT(!definition.HasStorageLimitBytes());
        UNIT_ASSERT_VALUES_EQUAL(definition.ConsumersSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(definition.GetConsumers(0).GetName(), "reader");
    }

    Y_UNIT_TEST(ShouldPublishWholeConfigWhenTopicIsAltered) {
        // given
        auto txEvent = MakeTopicTxEvent(NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup, NSchemeShard::TxAlterPQGroup);
        txEvent.MutableModifyScheme()->MutableAlterPersQueueGroup()->MutablePQTabletConfig();

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
        const auto& changes = handled.Events[0].GetTopicAltered().GetChanges();
        UNIT_ASSERT_VALUES_EQUAL(changes.GetLifetimeSeconds(), 3600);
        UNIT_ASSERT_VALUES_EQUAL(changes.ConsumersSize(), 1u);
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenPartitionOfTopicIsSplit) {
        // given
        auto txEvent = MakeTopicTxEvent(NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup, NSchemeShard::TxAlterPQGroup);
        txEvent.MutableModifyScheme()->MutableAlterPersQueueGroup()->AddSplit();

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT(handled.NotSupportedChanges.empty());
    }

    Y_UNIT_TEST(ShouldNotPublishPartitionCountWhenTopicSplitsItself) {
        // given
        auto txEvent = MakeTopicTxEvent(NKikimrSchemeOp::ESchemeOpCreatePersQueueGroup, NSchemeShard::TxCreatePQGroup);
        auto& strategy = *txEvent.MutableObjects(0)->MutableDescription()->MutablePersQueueGroup()
            ->MutablePQTabletConfig()->MutablePartitionStrategy();
        strategy.SetMinPartitionCount(2);
        strategy.SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        const auto& definition = handled.Events[0].GetTopicCreated().GetDefinition();
        UNIT_ASSERT(!definition.HasPartitions());
        UNIT_ASSERT_VALUES_EQUAL(definition.GetStrategy().GetMinPartitionCount(), 2u);
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenTopicIsReplica) {
        // given
        auto txEvent = MakeTopicTxEvent(NKikimrSchemeOp::ESchemeOpCreatePersQueueGroup, NSchemeShard::TxCreatePQGroup);
        txEvent.MutableObjects(0)->MutableDescription()->MutablePersQueueGroup()
            ->MutablePQTabletConfig()->SetReplicationSourceConsumer("replication");
        auto dropped = MakeTxEvent(8, NKikimrSchemeOp::ESchemeOpDropPersQueueGroup);
        AddObject(dropped, 70, TopicPath, NKikimrSchemeOp::EPathTypePersQueueGroup, NSchemeShard::TxDropPQGroup)
            .SetIsServiceObject(true);

        // when
        const auto handled = HandleSuccessfully(txEvent);
        const auto droppedHandled = HandleSuccessfully(dropped);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT(droppedHandled.Events.empty());
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenTopicKeepsSchemeEvents) {
        // given
        auto txEvent = MakeTopicTxEvent(NKikimrSchemeOp::ESchemeOpCreatePersQueueGroup, NSchemeShard::TxCreatePQGroup);
        txEvent.MutableObjects(0)->SetPath("/Root/scheme_events_outbox");

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
    }

    Y_UNIT_TEST(ShouldReportNotSupportedWhenTopicOfChangefeedIsAltered) {
        // given
        auto txEvent = MakeTopicTxEvent(NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup, NSchemeShard::TxAlterPQGroup);
        txEvent.MutableModifyScheme()->MutableAlterPersQueueGroup()->MutablePQTabletConfig();
        txEvent.MutableObjects(0)->SetParentPathType(NKikimrSchemeOp::EPathTypeCdcStream);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT_VALUES_EQUAL(handled.NotSupportedChanges.size(), 1u);
    }

    Y_UNIT_TEST(ShouldPublishNameWhenTopicIsDropped) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpDropPersQueueGroup);
        AddObject(txEvent, 70, TopicPath, NKikimrSchemeOp::EPathTypePersQueueGroup, NSchemeShard::TxDropPQGroup);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[0].GetTopicDropped().GetName(), "inbox");
    }

    Y_UNIT_TEST(ShouldPublishTypeAndTableWhenIndexIsDropped) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpDropIndex);
        AddTable(txEvent, NSchemeShard::TxDropTableIndexAtMainTable);
        AddIndex(txEvent, 43, "by_name", NSchemeShard::TxDropTableIndex);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
        const auto& dropped = handled.Events[0].GetIndexDropped();
        UNIT_ASSERT_VALUES_EQUAL(dropped.GetName(), "by_name");
        UNIT_ASSERT_VALUES_EQUAL(dropped.GetTable().GetId(), "41:42");
        UNIT_ASSERT(dropped.GetIndexType() == NKikimrSchemeOp::EIndexTypeGlobalAsync);
    }

    Y_UNIT_TEST(ShouldPublishBothNamesAndDropOfReplacedWhenIndexIsRenamed) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpMoveIndex);
        AddTable(txEvent, NSchemeShard::TxUpdateMainTableOnIndexMove);
        AddIndex(txEvent, 43, "by_name", NSchemeShard::TxDropTableIndex);
        AddIndex(txEvent, 60, "by_name", NSchemeShard::TxMoveTableIndex).SetSourcePath(TablePath + "/by_old_name");

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[0].GetEntity().GetId(), "41:43");
        UNIT_ASSERT(handled.Events[0].HasIndexDropped());
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[1].GetEntity().GetId(), "41:60");
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[1].GetIndexRenamed().GetName(), "by_old_name");
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[1].GetIndexRenamed().GetNewName(), "by_name");
    }

    Y_UNIT_TEST(ShouldPublishCreatedWhenRebuiltIndexReplacesOldOne) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpMoveIndex);
        auto& table = AddTable(txEvent, NSchemeShard::TxUpdateMainTableOnIndexMove);
        DescribeIndexedTable(table);
        table.MutableDescription()->MutableTable()->MutableTableIndexes(0)->SetLocalPathId(60);
        AddIndex(txEvent, 43, "by_name", NSchemeShard::TxDropTableIndex);
        AddIndex(txEvent, 60, "by_name", NSchemeShard::TxMoveTableIndex)
            .SetSourcePath(TablePath + "/__ydb_rebuild_281474976710760");

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 2u);
        UNIT_ASSERT(handled.Events[0].HasIndexDropped());
        UNIT_ASSERT(handled.Events[1].HasIndexCreated());
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[1].GetEntity().GetId(), "41:60");
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenRebuildOfIndexIsCancelled) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpDropIndex);
        AddTable(txEvent, NSchemeShard::TxDropTableIndexAtMainTable);
        AddIndex(txEvent, 43, "__ydb_rebuild_281474976710760", NSchemeShard::TxDropTableIndex);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
    }
}

}
