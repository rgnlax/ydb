#include "mocks.h"

#include <ydb/core/tx/replication/scheme_events/dispatcher.h>

namespace NKikimr::NReplication::NSchemeEvents {

using namespace NTesting;

namespace {

THandledTxEvent HandleSuccessfully(const NKikimrScheme::TTxEvent& txEvent) {
    auto result = HandleTxEvent(txEvent);
    if (const auto* error = std::get_if<TError>(&result)) {
        UNIT_FAIL(error->Message);
    }
    return std::get<THandledTxEvent>(std::move(result));
}

void AssertUnsupported(const NKikimrScheme::TTxEvent& txEvent) {
    const auto result = HandleTxEvent(txEvent);
    UNIT_ASSERT(std::holds_alternative<TError>(result));
    UNIT_ASSERT_VALUES_EQUAL(
        static_cast<int>(std::get<TError>(result).Code),
        static_cast<int>(Ydb::StatusIds::UNSUPPORTED));
}

}

Y_UNIT_TEST_SUITE(TSchemeEventDispatcherTest) {
    Y_UNIT_TEST(ShouldPublishDescribedPropertiesWhenResourcePoolIsCreated) {
        // given
        const auto txEvent = MakeCreatePoolTxEvent(7);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
        const auto& event = handled.Events[0];
        UNIT_ASSERT(event.GetEventType() == NKikimrReplicationSchemeEvents::RESOURCE_POOL_CREATED);
        UNIT_ASSERT(event.GetEntity().GetType() == NKikimrReplicationSchemeEvents::ENTITY_TYPE_RESOURCE_POOL);
        UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetId(), "41:57");
        UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetPath(), PoolPath);
        UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetVersion(), 3u);
        const auto& created = event.GetResourcePoolCreated();
        UNIT_ASSERT_VALUES_EQUAL(created.GetName(), "pool27");
        UNIT_ASSERT_VALUES_EQUAL(created.GetDatabase().GetId(), "40:9");
        UNIT_ASSERT_VALUES_EQUAL(created.GetDatabase().GetPath(), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(created.GetDefinition().GetProperties().size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(created.GetDefinition().GetProperties().at("concurrent_query_limit"), "5");
    }

    Y_UNIT_TEST(ShouldPublishOnlyRequestedPropertiesWhenResourcePoolIsAltered) {
        // given
        const auto txEvent = MakeAlterPoolTxEvent(7, "2");

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
        UNIT_ASSERT(handled.Events[0].GetEventType() == NKikimrReplicationSchemeEvents::RESOURCE_POOL_ALTERED);
        const auto& changes = handled.Events[0].GetResourcePoolAltered().GetChanges().GetProperties();
        UNIT_ASSERT_VALUES_EQUAL(changes.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(changes.at("concurrent_query_limit"), "2");
    }

    Y_UNIT_TEST(ShouldPublishNameWithoutVersionWhenResourcePoolIsDropped) {
        // given
        const auto txEvent = MakeDropPoolTxEvent(7);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
        UNIT_ASSERT(handled.Events[0].GetEventType() == NKikimrReplicationSchemeEvents::RESOURCE_POOL_DROPPED);
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[0].GetResourcePoolDropped().GetName(), "pool27");
        UNIT_ASSERT(!handled.Events[0].GetEntity().HasVersion());
    }

    Y_UNIT_TEST(ShouldPublishTableAndIndexWhenIndexedTableIsCreated) {
        // given
        const auto txEvent = MakeCreateIndexedTableTxEvent(7);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.NotSupportedChanges.empty());
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 2u);

        const auto& table = handled.Events[0];
        UNIT_ASSERT(table.GetEventType() == NKikimrReplicationSchemeEvents::TABLE_CREATED);
        UNIT_ASSERT_VALUES_EQUAL(table.GetEntity().GetId(), "41:42");
        UNIT_ASSERT_VALUES_EQUAL(table.GetTableCreated().GetName(), "orders");
        const auto& definition = table.GetTableCreated().GetDefinition();
        UNIT_ASSERT_VALUES_EQUAL(definition.ColumnsSize(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(definition.GetColumns(0).GetName(), "id");
        UNIT_ASSERT_VALUES_EQUAL(definition.GetColumns(0).GetType(), "Uint64");
        UNIT_ASSERT(definition.GetColumns(0).GetNotNull());
        UNIT_ASSERT_VALUES_EQUAL(definition.PrimaryKeySize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(definition.GetPrimaryKey(0), "id");

        const auto& index = handled.Events[1];
        UNIT_ASSERT(index.GetEventType() == NKikimrReplicationSchemeEvents::INDEX_CREATED);
        UNIT_ASSERT_VALUES_EQUAL(index.GetEntity().GetId(), "41:43");
        UNIT_ASSERT_VALUES_EQUAL(index.GetEntity().GetPath(), "/Root/orders/by_name");
        UNIT_ASSERT_VALUES_EQUAL(index.GetIndexCreated().GetName(), "by_name");
        UNIT_ASSERT_VALUES_EQUAL(index.GetIndexCreated().GetTable().GetId(), "41:42");
        UNIT_ASSERT_VALUES_EQUAL(index.GetIndexCreated().GetDefinition().GetKeyColumnNames(0), "name");
    }

    Y_UNIT_TEST(ShouldReportMissingPartsWhenCreatedTableHasThem) {
        // given
        auto txEvent = MakeCreateIndexedTableTxEvent(7);
        auto& table = *txEvent.MutableObjects(0)->MutableDescription()->MutableTable();
        table.MutableColumns(0)->SetDefaultFromSequence("_serial_column_id");
        table.MutableColumns(1)->MutableDefaultFromLiteral();
        table.MutablePartitionConfig()->AddTiers();
        table.AddMultiColumnStatistics();

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(handled.NotSupportedChanges.size(), 4u);
    }

    Y_UNIT_TEST(ShouldReportNothingWhenOnlyServiceTablesAreCopied) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables);
        AddObject(txEvent, 42, TablePath, NKikimrSchemeOp::EPathTypeTable, NSchemeShard::TxCopyTable)
            .SetIsServiceTable(true);
        AddIndexObjects(txEvent, NSchemeShard::TxCreateTableIndex, NSchemeShard::TxCopyTable);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT(handled.NotSupportedChanges.empty());
    }

    Y_UNIT_TEST(ShouldReportNotSupportedWhenUserTableIsCopied) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables);
        AddObject(txEvent, 42, TablePath, NKikimrSchemeOp::EPathTypeTable, NSchemeShard::TxCopyTable);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.NotSupportedChanges.size(), 1u);
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenBackupTableIsDropped) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpDropTable);
        AddObject(txEvent, 42, TablePath, NKikimrSchemeOp::EPathTypeTable, NSchemeShard::TxDropTable)
            .SetIsServiceTable(true);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenBackupTableIsCreated) {
        // given
        auto txEvent = MakeCreateIndexedTableTxEvent(7);
        txEvent.MutableObjects(0)->SetIsServiceTable(true);
        txEvent.MutableObjects(0)->ClearDescription();

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
    }

    Y_UNIT_TEST(ShouldReportDirectoryWhenItIsCreatedWithTable) {
        // given
        auto txEvent = MakeCreateIndexedTableTxEvent(7);
        AddObject(txEvent, 41, "/Root/dir", NKikimrSchemeOp::EPathTypeDir, NSchemeShard::TxMkDir);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(handled.NotSupportedChanges.size(), 1u);
    }

    Y_UNIT_TEST(ShouldPublishOneEventWhenIndexedTableIsDropped) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpDropTable);
        AddObject(txEvent, 42, TablePath, NKikimrSchemeOp::EPathTypeTable, NSchemeShard::TxDropTable);
        AddIndexObjects(txEvent, NSchemeShard::TxDropTableIndex, NSchemeShard::TxDropTable);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
        UNIT_ASSERT(handled.Events[0].GetEventType() == NKikimrReplicationSchemeEvents::TABLE_DROPPED);
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[0].GetTableDropped().GetName(), "orders");
    }

    Y_UNIT_TEST(ShouldPublishIndexWhenIndexBuildIsApplied) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpApplyIndexBuild);
        txEvent.MutableModifyScheme()->MutableApplyIndexBuild()->SetIndexName("by_name");
        DescribeIndexedTable(AddObject(
            txEvent, 42, TablePath, NKikimrSchemeOp::EPathTypeTable, NSchemeShard::TxFinalizeBuildIndex));
        AddIndexObjects(txEvent, NSchemeShard::TxAlterTableIndex, NSchemeShard::TxAlterTable);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
        UNIT_ASSERT(handled.Events[0].GetEventType() == NKikimrReplicationSchemeEvents::INDEX_CREATED);
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[0].GetEntity().GetId(), "41:43");
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenTemporaryIndexOfRebuildIsApplied) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpApplyIndexBuild);
        txEvent.MutableModifyScheme()->MutableApplyIndexBuild()->SetIndexName("__ydb_rebuild_281474976710760");

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT(handled.NotSupportedChanges.empty());
    }

    Y_UNIT_TEST(ShouldReportNotSupportedWhenColumnBuildIsApplied) {
        // given
        const auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpApplyIndexBuild);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT_VALUES_EQUAL(handled.NotSupportedChanges.size(), 1u);
    }

    Y_UNIT_TEST(ShouldReportDifferentReasonsWhenTableIsMovedAndCreatedFromQuery) {
        // given
        auto moved = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpMoveTable);
        AddObject(moved, 45, TablePath, NKikimrSchemeOp::EPathTypeTable, NSchemeShard::TxMoveTable)
            .SetSourcePath("/Root/old_orders");
        auto createdFromQuery = MakeTxEvent(8, NKikimrSchemeOp::ESchemeOpMoveTable);
        AddObject(createdFromQuery, 45, TablePath, NKikimrSchemeOp::EPathTypeTable, NSchemeShard::TxMoveTable)
            .SetSourcePath("/Root/.tmp/sessions/session/Root/orders");

        // when
        const auto handledMoved = HandleSuccessfully(moved);
        const auto handledCreatedFromQuery = HandleSuccessfully(createdFromQuery);

        // then
        UNIT_ASSERT(handledMoved.Events.empty());
        UNIT_ASSERT(handledCreatedFromQuery.Events.empty());
        UNIT_ASSERT_VALUES_EQUAL(handledMoved.NotSupportedChanges.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(handledCreatedFromQuery.NotSupportedChanges.size(), 1u);
        UNIT_ASSERT_VALUES_UNEQUAL(
            handledMoved.NotSupportedChanges[0], handledCreatedFromQuery.NotSupportedChanges[0]);
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenOperationIsAborted) {
        // given
        auto txEvent = MakeCreateIndexedTableTxEvent(7);
        txEvent.SetAborted(true);
        txEvent.MutableObjects(0)->ClearDescription();

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT(handled.NotSupportedChanges.empty());
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenOperationIsSkipped) {
        // given
        const auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpCreateIndexBuild);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT(handled.NotSupportedChanges.empty());
    }

    Y_UNIT_TEST(ShouldReportNotSupportedWhenViewIsCreated) {
        // given
        const auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpCreateView);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT_VALUES_EQUAL(handled.NotSupportedChanges.size(), 1u);
    }

    Y_UNIT_TEST(ShouldFailWhenOperationTypeIsUnknown) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpCreateView);

        // when
        txEvent.SetOperationType(100500);

        // then
        AssertUnsupported(txEvent);
    }

    Y_UNIT_TEST(ShouldFailWhenOperationTypeIsAbsent) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpCreateView);

        // when
        txEvent.ClearOperationType();

        // then
        AssertUnsupported(txEvent);
    }

    Y_UNIT_TEST(ShouldFailWhenCreatedTableIsNotDescribed) {
        // given
        auto txEvent = MakeCreateIndexedTableTxEvent(7);
        txEvent.MutableObjects(0)->ClearDescription();

        // when
        const auto result = HandleTxEvent(txEvent);

        // then
        UNIT_ASSERT(std::holds_alternative<TError>(result));
    }
}

}
