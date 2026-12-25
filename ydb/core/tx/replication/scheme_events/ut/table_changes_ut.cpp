#include "mocks.h"

#include <ydb/core/protos/index_builder.pb.h>
#include <ydb/public/api/protos/ydb_value.pb.h>

namespace NKikimr::NReplication::NSchemeEvents {

using namespace NTesting;

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;

NKikimrSchemeOp::TColumnDescription& AddDescribedColumn(TTxEvent& txEvent, ui32 id, const TString& name) {
    auto& column = *txEvent.MutableObjects(0)->MutableDescription()->MutableTable()->AddColumns();
    column.SetId(id);
    column.SetName(name);
    column.SetType("Int32");
    return column;
}

TTxEvent MakeAlterTableTxEvent() {
    auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpAlterTable);
    AddObject(txEvent, 42, TablePath, NKikimrSchemeOp::EPathTypeTable, NSchemeShard::TxAlterTable);
    AddDescribedColumn(txEvent, 1, "id");
    AddDescribedColumn(txEvent, 2, "amount");
    return txEvent;
}

NKikimrSchemeOp::TTableDescription& GetRequest(TTxEvent& txEvent) {
    return *txEvent.MutableModifyScheme()->MutableAlterTable();
}

TEvent HandleSingleEvent(const TTxEvent& txEvent) {
    auto handled = HandleSuccessfully(txEvent);
    UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
    UNIT_ASSERT(handled.NotSupportedChanges.empty());
    return handled.Events[0];
}

}

Y_UNIT_TEST_SUITE(TTableChangeEventsTest) {
    Y_UNIT_TEST(ShouldPublishOnlyRequestedChangesWhenTableIsAltered) {
        // given
        auto txEvent = MakeAlterTableTxEvent();
        auto& request = GetRequest(txEvent);
        auto& added = *request.AddColumns();
        added.SetName("amount");
        added.SetType("Int32");
        request.AddDropColumns()->SetName("old");
        request.MutablePartitionConfig()->MutablePartitioningPolicy()->SetMinPartitionsCount(5);

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        const auto& changes = event.GetTableAltered().GetChanges();
        UNIT_ASSERT_VALUES_EQUAL(event.GetTableAltered().GetName(), "orders");
        UNIT_ASSERT_VALUES_EQUAL(changes.AddedColumnsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(changes.GetAddedColumns(0).GetId(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(changes.DroppedColumnsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(changes.GetDroppedColumns(0), "old");
        UNIT_ASSERT_VALUES_EQUAL(changes.GetSettings().GetPartitioningPolicy().GetMinPartitionsCount(), 5u);
        UNIT_ASSERT(!changes.GetSettings().HasTTLSettings());
    }

    Y_UNIT_TEST(ShouldPublishFamilyWhenColumnIsMovedToIt) {
        // given
        auto txEvent = MakeAlterTableTxEvent();
        txEvent.MutableObjects(0)->MutableDescription()->MutableTable()->MutableColumns(1)->SetFamily(3);
        auto& column = *GetRequest(txEvent).AddColumns();
        column.SetName("amount");
        column.SetFamilyName("cold");

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(event.GetTableAltered().GetChanges().GetChangedFamilies().at("amount"), 3u);
    }

    Y_UNIT_TEST(ShouldPublishConstraintsWhenDefaultIsSetAndDropped) {
        // given
        auto changed = MakeAlterTableTxEvent();
        auto dropped = changed;
        auto& column = *GetRequest(changed).AddColumns();
        column.SetName("amount");
        column.MutableDefaultFromLiteral()->mutable_value()->set_int32_value(5);
        auto& withoutDefault = *GetRequest(dropped).AddColumns();
        withoutDefault.SetName("amount");
        withoutDefault.SetEmptyDefault(google::protobuf::NULL_VALUE);

        // when
        const auto changedEvent = HandleSingleEvent(changed);
        const auto droppedEvent = HandleSingleEvent(dropped);

        // then
        const auto& constraint = changedEvent.GetColumnConstraintsChanged().GetChanges().GetColumns(0);
        UNIT_ASSERT_VALUES_EQUAL(constraint.GetType(), "Int32");
        UNIT_ASSERT_VALUES_EQUAL(constraint.GetDefaultFromLiteral().value().int32_value(), 5);
        UNIT_ASSERT(!constraint.HasNotNull());
        UNIT_ASSERT(droppedEvent.GetColumnConstraintsChanged().GetChanges().GetColumns(0).GetDropDefault());
    }

    Y_UNIT_TEST(ShouldPublishOnlyFinalStepWhenNotNullIsSet) {
        // given
        auto started = MakeAlterTableTxEvent();
        auto finished = started;
        auto failed = started;
        auto& startedColumn = *GetRequest(started).AddColumns();
        startedColumn.SetName("amount");
        startedColumn.SetSetNotNullInProgress(true);
        auto& finishedColumn = *GetRequest(finished).AddColumns();
        finishedColumn.SetName("amount");
        finishedColumn.SetSetNotNullInProgress(false);
        finishedColumn.SetNotNull(true);
        auto& failedColumn = *GetRequest(failed).AddColumns();
        failedColumn.SetName("amount");
        failedColumn.SetSetNotNullInProgress(false);

        // when
        const auto startedHandled = HandleSuccessfully(started);
        const auto finishedEvent = HandleSingleEvent(finished);
        const auto failedHandled = HandleSuccessfully(failed);

        // then
        UNIT_ASSERT(startedHandled.Events.empty());
        UNIT_ASSERT(failedHandled.Events.empty());
        const auto& changes = finishedEvent.GetColumnConstraintsChanged().GetChanges();
        UNIT_ASSERT(changes.GetValidateNotNull());
        UNIT_ASSERT(changes.GetColumns(0).GetNotNull());
    }

    Y_UNIT_TEST(ShouldPublishColumnWithBackfillOnlyWhenItsBuildIsApplied) {
        // given
        auto started = MakeAlterTableTxEvent();
        auto& building = *GetRequest(started).AddColumns();
        building.SetName("amount");
        building.SetType("Int32");
        building.SetIsBuildInProgress(true);
        auto applied = MakeAlterTableTxEvent();
        applied.SetOperationType(static_cast<ui32>(NKikimrSchemeOp::ESchemeOpApplyIndexBuild));
        auto& built = *applied.MutableModifyScheme()->MutableInitiateColumnBuild()->add_column();
        built.SetColumnName("amount");
        built.SetNotNull(true);
        built.mutable_default_from_literal()->mutable_value()->set_int32_value(5);

        // when
        const auto startedHandled = HandleSuccessfully(started);
        const auto appliedEvent = HandleSingleEvent(applied);

        // then
        UNIT_ASSERT(startedHandled.Events.empty());
        const auto& changes = appliedEvent.GetColumnConstraintsChanged().GetChanges();
        UNIT_ASSERT(changes.GetBackfill());
        UNIT_ASSERT_VALUES_EQUAL(changes.GetColumns(0).GetType(), "Int32");
        UNIT_ASSERT_VALUES_EQUAL(changes.GetColumns(0).GetDefaultFromLiteral().value().int32_value(), 5);
    }

    Y_UNIT_TEST(ShouldPublishSequenceWhenBuiltColumnTakesValuesFromIt) {
        // given
        auto txEvent = MakeAlterTableTxEvent();
        txEvent.SetOperationType(static_cast<ui32>(NKikimrSchemeOp::ESchemeOpApplyIndexBuild));
        auto& sequence = *txEvent.MutableObjects(0)->MutableDescription()->MutableTable()->AddSequences();
        sequence.SetName("numbers");
        sequence.MutablePathId()->SetOwnerId(SchemeShardId);
        sequence.MutablePathId()->SetLocalId(80);
        auto& built = *txEvent.MutableModifyScheme()->MutableInitiateColumnBuild()->add_column();
        built.SetColumnName("amount");
        built.set_default_from_sequence(TablePath + "/numbers");
        built.mutable_default_from_literal()->mutable_type();

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        const auto& column = event.GetColumnConstraintsChanged().GetChanges().GetColumns(0);
        UNIT_ASSERT(!column.HasDefaultFromLiteral());
        UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromSequence().GetId(), "41:80");
    }

    Y_UNIT_TEST(ShouldPublishColumnAndKeyWhenPrimaryKeyIsExtended) {
        // given
        auto txEvent = MakeAlterTableTxEvent();
        auto& request = GetRequest(txEvent);
        auto& added = *request.AddColumns();
        added.SetName("amount");
        added.SetType("Int32");
        request.AddKeyColumnNames("id");
        request.AddKeyColumnNames("amount");

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 2u);
        UNIT_ASSERT(handled.Events[0].HasTableAltered());
        const auto& changes = handled.Events[1].GetPrimaryKeyExtended().GetChanges();
        UNIT_ASSERT_VALUES_EQUAL(changes.GetPreviousPrimaryKeySize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(changes.PrimaryKeySize(), 2u);
    }

    Y_UNIT_TEST(ShouldReportNotCarriedChangesWhenTableIsAltered) {
        // given
        auto txEvent = MakeAlterTableTxEvent();
        GetRequest(txEvent).MutablePartitionConfig()->AddTiers();
        GetRequest(txEvent).AddMultiColumnStatistics();

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT_VALUES_EQUAL(handled.NotSupportedChanges.size(), 2u);
    }

    Y_UNIT_TEST(ShouldPublishIndexSettingsWhenIndexTableIsAltered) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpAlterTable);
        AddIndexObjects(txEvent, NSchemeShard::TxAlterTableIndex, NSchemeShard::TxAlterTable);
        GetRequest(txEvent).MutablePartitionConfig()->MutablePartitioningPolicy()->SetMinPartitionsCount(5);

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        const auto& altered = event.GetIndexAltered();
        UNIT_ASSERT_VALUES_EQUAL(altered.GetName(), "by_name");
        UNIT_ASSERT_VALUES_EQUAL(altered.GetTable().GetPath(), TablePath);
        UNIT_ASSERT_VALUES_EQUAL(altered.GetChanges().GetPartitioningPolicy().GetMinPartitionsCount(), 5u);
    }

    Y_UNIT_TEST(ShouldPublishPreviousTableWhenTableIsMoved) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpMoveTable);
        auto& table = AddObject(txEvent, 45, TablePath, NKikimrSchemeOp::EPathTypeTable, NSchemeShard::TxMoveTable);
        table.SetSourcePath("/Root/old_orders");
        table.MutableSourcePathId()->SetOwnerId(SchemeShardId);
        table.MutableSourcePathId()->SetLocalId(42);
        DescribeIndexedTable(table);

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        const auto& moved = event.GetTableMoved();
        UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetId(), "41:45");
        UNIT_ASSERT_VALUES_EQUAL(moved.GetPreviousTable().GetId(), "41:42");
        UNIT_ASSERT_VALUES_EQUAL(moved.GetPreviousTable().GetPath(), "/Root/old_orders");
        UNIT_ASSERT_VALUES_EQUAL(moved.GetDefinition().ColumnsSize(), 2u);
    }

    Y_UNIT_TEST(ShouldPublishCreatedWhenTableIsMovedFromSessionDirectory) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpMoveTable);
        auto& table = AddObject(txEvent, 45, TablePath, NKikimrSchemeOp::EPathTypeTable, NSchemeShard::TxMoveTable);
        table.SetSourcePath("/Root/.tmp/sessions/id/Root/orders");
        table.MutableDescription()->MutableTable()->SetName("orders");

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(event.GetTableCreated().GetName(), "orders");
    }

    Y_UNIT_TEST(ShouldPublishSchemaVersionWhenTableIsTruncated) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpTruncateTable);
        auto& table = AddObject(
            txEvent, 42, TablePath, NKikimrSchemeOp::EPathTypeTable, NSchemeShard::TxTruncateTable);
        table.MutableDescription()->MutableTable()->SetTableSchemaVersion(8);
        AddIndexObjects(txEvent, NSchemeShard::TxTruncateTable, NSchemeShard::TxTruncateTable);

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(event.GetTableTruncated().GetName(), "orders");
        UNIT_ASSERT_VALUES_EQUAL(event.GetTableTruncated().GetSourceSchemaVersion(), 8u);
    }
}

}
