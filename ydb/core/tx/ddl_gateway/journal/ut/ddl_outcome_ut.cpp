#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_outcome.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDdlGateway {

namespace {

constexpr ui64 TxId = 560;
constexpr ui64 AnotherTxId = 559;
const TInstant Now = TInstant::Seconds(1000);

NKikimrScheme::TEvDescribeSchemeResult MakeTable(ui64 localPathId, ui64 version, ui64 createTxId) {
    NKikimrScheme::TEvDescribeSchemeResult result;
    result.SetPath("/Root/orders");
    auto& description = *result.MutablePathDescription();
    auto& self = *description.MutableSelf();
    self.SetSchemeshardId(41);
    self.SetPathId(localPathId);
    self.SetPathType(NKikimrSchemeOp::EPathTypeTable);
    self.SetCreateTxId(createTxId);
    self.SetCreateStep(9100);
    self.MutableVersion()->SetGeneralVersion(version);
    description.MutableTable()->SetName("orders");
    return result;
}

NKikimrScheme::TEvDescribeSchemeResult MakeIndexedTable(ui64 localPathId, ui64 version, ui64 createTxId) {
    auto result = MakeTable(localPathId, version, createTxId);
    auto& index = *result.MutablePathDescription()->MutableTable()->AddTableIndexes();
    index.SetName("by_name");
    index.SetPathOwnerId(41);
    index.SetLocalPathId(localPathId + 1);
    return result;
}

NKikimrDdlGateway::TDdlChange MakeChange(
    NKikimrSchemeOp::EOperationType operationType,
    const std::optional<NKikimrScheme::TEvDescribeSchemeResult>& before)
{
    NKikimrDdlGateway::TDdlChange change;
    auto& txEvent = *change.MutableTxEvent();
    txEvent.SetTxId(TxId);
    txEvent.SetOperationType(static_cast<ui32>(operationType));
    txEvent.MutableModifyScheme()->SetOperationType(operationType);
    auto& target = *change.AddTargets();
    target.SetPath("/Root/orders");
    if (before) {
        const auto object = ParseDdlObject(*before);
        *target.MutableObjectBefore() = object.Object;
        for (const auto& index : object.Indexes) {
            *target.AddIndexPathIdsBefore() = index.GetPathId();
        }
    }
    return change;
}

std::optional<NKikimrScheme::TTxEvent> Complete(
    NKikimrDdlGateway::TDdlChange change,
    const std::optional<NKikimrScheme::TEvDescribeSchemeResult>& after)
{
    TVector<std::optional<TDdlObject>> objectsAfter(1);
    if (after) {
        objectsAfter[0] = ParseDdlObject(*after);
    }
    return CompleteTxEvent(std::move(change), std::move(objectsAfter), Now);
}

}

Y_UNIT_TEST_SUITE(TDdlOutcomeTest) {
    Y_UNIT_TEST(ShouldRecordTableAndIndexWhenIndexedTableIsCreated) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpCreateIndexedTable, std::nullopt);

        // when
        const auto txEvent = Complete(std::move(change), MakeIndexedTable(42, 1, TxId));

        // then
        UNIT_ASSERT(txEvent);
        UNIT_ASSERT_VALUES_EQUAL(txEvent->ObjectsSize(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(txEvent->GetObjects(0).GetTxType(), static_cast<ui32>(NSchemeShard::TxCreateTable));
        UNIT_ASSERT(txEvent->GetObjects(0).GetDescription().HasTable());
        UNIT_ASSERT(!txEvent->GetObjects(0).GetDescription().HasSelf());
        UNIT_ASSERT_VALUES_EQUAL(txEvent->GetObjects(1).GetPath(), "/Root/orders/by_name");
        UNIT_ASSERT_VALUES_EQUAL(txEvent->GetPlanStep(), 9100u);
    }

    Y_UNIT_TEST(ShouldNotRecordTableWhenAnotherDdlCreatedIt) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpCreateTable, std::nullopt);

        // when
        const auto txEvent = Complete(std::move(change), MakeTable(42, 1, AnotherTxId));

        // then
        UNIT_ASSERT(!txEvent);
    }

    Y_UNIT_TEST(ShouldRecordTableWithoutVersionWhenTableIsDropped) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpDropTable, MakeTable(42, 5, AnotherTxId));

        // when
        const auto txEvent = Complete(std::move(change), std::nullopt);

        // then
        UNIT_ASSERT(txEvent);
        const auto& object = txEvent->GetObjects(0);
        UNIT_ASSERT_VALUES_EQUAL(object.GetTxType(), static_cast<ui32>(NSchemeShard::TxDropTable));
        UNIT_ASSERT_VALUES_EQUAL(object.GetPath(), "/Root/orders");
        UNIT_ASSERT(!object.HasVersion());
        UNIT_ASSERT(!object.HasDescription());
    }

    Y_UNIT_TEST(ShouldNotRecordDdlWhenObjectIsNotChanged) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpAlterTable, MakeTable(42, 5, AnotherTxId));

        // when
        const auto txEvent = Complete(std::move(change), MakeTable(42, 5, AnotherTxId));

        // then
        UNIT_ASSERT(!txEvent);
    }

    Y_UNIT_TEST(ShouldRecordNewTableWhenTableWithSameNameIsRecreated) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpCreateTable, MakeTable(42, 5, AnotherTxId));

        // when
        const auto txEvent = Complete(std::move(change), MakeTable(43, 1, TxId));

        // then
        UNIT_ASSERT(txEvent);
        UNIT_ASSERT_VALUES_EQUAL(txEvent->GetObjects(0).GetPathId().GetLocalId(), 43u);
    }

    Y_UNIT_TEST(ShouldRecordIndexOnlyWhenIndexBuildIsApplied) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpApplyIndexBuild, MakeTable(42, 5, AnotherTxId));
        change.MutableTxEvent()->MutableModifyScheme()->MutableApplyIndexBuild()->SetIndexName("by_name");
        const auto failedChange = change;

        // when
        const auto applied = Complete(std::move(change), MakeIndexedTable(42, 6, AnotherTxId));
        const auto failed = Complete(failedChange, MakeTable(42, 6, AnotherTxId));

        // then
        UNIT_ASSERT(applied);
        UNIT_ASSERT_VALUES_EQUAL(applied->GetObjects(1).GetPath(), "/Root/orders/by_name");
        UNIT_ASSERT(!failed);
    }

    Y_UNIT_TEST(ShouldNotRecordIndexBuildWhenTableIsDroppedAfterIt) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpApplyIndexBuild, MakeTable(42, 5, AnotherTxId));
        change.MutableTxEvent()->MutableModifyScheme()->MutableApplyIndexBuild()->SetIndexName("by_name");

        // when
        const auto txEvent = Complete(std::move(change), std::nullopt);

        // then
        UNIT_ASSERT(!txEvent);
    }

    Y_UNIT_TEST(ShouldNotRecordIndexWhenItExistedBeforeBuild) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpApplyIndexBuild, MakeIndexedTable(42, 5, AnotherTxId));
        change.MutableTxEvent()->MutableModifyScheme()->MutableApplyIndexBuild()->SetIndexName("by_name");

        // when
        const auto txEvent = Complete(std::move(change), MakeIndexedTable(42, 6, AnotherTxId));

        // then
        UNIT_ASSERT(!txEvent);
    }
}

}
