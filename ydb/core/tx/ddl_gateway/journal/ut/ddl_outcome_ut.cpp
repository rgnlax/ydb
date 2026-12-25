#include <ydb/core/protos/index_builder.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/protos/pathid.pb.h>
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
    index.SetType(NKikimrSchemeOp::EIndexTypeGlobalAsync);
    index.SetState(NKikimrSchemeOp::EIndexStateReady);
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
        for (const auto& child : object.Children) {
            *target.AddChildrenBefore() = child;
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
    return CompleteTxEvent(std::move(change), std::move(objectsAfter), {}, Now);
}

NKikimrScheme::TEvDescribeSchemeResult MakeObject(NKikimrSchemeOp::EPathType pathType, ui64 version, ui64 createTxId) {
    NKikimrScheme::TEvDescribeSchemeResult result;
    result.SetPath("/Root/orders");
    auto& self = *result.MutablePathDescription()->MutableSelf();
    self.SetSchemeshardId(41);
    self.SetPathId(42);
    self.SetPathType(pathType);
    self.SetCreateTxId(createTxId);
    self.MutableVersion()->SetGeneralVersion(version);
    return result;
}

NKikimrScheme::TEvDescribeSchemeResult MakeTableWithStream(ui64 version, NKikimrSchemeOp::ECdcStreamState state) {
    auto result = MakeTable(42, version, AnotherTxId);
    auto& stream = *result.MutablePathDescription()->MutableTable()->AddCdcStreams();
    stream.SetName("changes");
    stream.MutablePathId()->SetOwnerId(41);
    stream.MutablePathId()->SetLocalId(50);
    stream.SetState(state);
    return result;
}

void CheckObject(
    const NKikimrScheme::TTxEventObject& object,
    const TString& path,
    ui64 localPathId,
    NSchemeShard::ETxType txType)
{
    UNIT_ASSERT_VALUES_EQUAL(object.GetPath(), path);
    UNIT_ASSERT_VALUES_EQUAL(object.GetPathId().GetLocalId(), localPathId);
    UNIT_ASSERT_VALUES_EQUAL(object.GetTxType(), static_cast<ui32>(txType));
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

    Y_UNIT_TEST(ShouldRecordIndexWithTypeWhenItIsDropped) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpDropIndex, MakeIndexedTable(42, 5, AnotherTxId));
        change.MutableTxEvent()->MutableModifyScheme()->MutableDropIndex()->SetIndexName("by_name");

        // when
        const auto txEvent = Complete(std::move(change), MakeTable(42, 6, AnotherTxId));

        // then
        UNIT_ASSERT(txEvent);
        UNIT_ASSERT_VALUES_EQUAL(txEvent->ObjectsSize(), 2u);
        CheckObject(txEvent->GetObjects(0), "/Root/orders", 42, NSchemeShard::TxDropTableIndexAtMainTable);
        CheckObject(txEvent->GetObjects(1), "/Root/orders/by_name", 43, NSchemeShard::TxDropTableIndex);
        UNIT_ASSERT(txEvent->GetObjects(1).GetIndexType() == NKikimrSchemeOp::EIndexTypeGlobalAsync);
        UNIT_ASSERT(txEvent->GetObjects(1).GetParentPathType() == NKikimrSchemeOp::EPathTypeTable);
    }

    Y_UNIT_TEST(ShouldRecordOnlyMovedIndexWhenIndexIsRenamed) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpMoveIndex, MakeIndexedTable(42, 5, AnotherTxId));
        auto& moveIndex = *change.MutableTxEvent()->MutableModifyScheme()->MutableMoveIndex();
        moveIndex.SetSrcPath("by_name");
        moveIndex.SetDstPath("by_new_name");
        auto after = MakeIndexedTable(42, 6, AnotherTxId);
        auto& index = *after.MutablePathDescription()->MutableTable()->MutableTableIndexes(0);
        index.SetName("by_new_name");
        index.SetLocalPathId(60);

        // when
        const auto txEvent = Complete(std::move(change), after);

        // then
        UNIT_ASSERT(txEvent);
        UNIT_ASSERT_VALUES_EQUAL(txEvent->ObjectsSize(), 2u);
        const auto& moved = txEvent->GetObjects(1);
        CheckObject(moved, "/Root/orders/by_new_name", 60, NSchemeShard::TxMoveTableIndex);
        UNIT_ASSERT_VALUES_EQUAL(moved.GetSourcePath(), "/Root/orders/by_name");
        UNIT_ASSERT_VALUES_EQUAL(moved.GetSourcePathId().GetLocalId(), 43u);
    }

    Y_UNIT_TEST(ShouldRecordDroppedAndMovedIndexWhenRebuiltIndexReplacesOldOne) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpMoveIndex, MakeIndexedTable(42, 5, AnotherTxId));
        auto& moveIndex = *change.MutableTxEvent()->MutableModifyScheme()->MutableMoveIndex();
        moveIndex.SetSrcPath("__ydb_rebuild_560");
        moveIndex.SetDstPath("by_name");
        const auto failedChange = change;
        auto after = MakeIndexedTable(42, 6, AnotherTxId);
        after.MutablePathDescription()->MutableTable()->MutableTableIndexes(0)->SetLocalPathId(60);

        // when
        const auto rebuilt = Complete(std::move(change), after);
        const auto failed = Complete(failedChange, MakeIndexedTable(42, 6, AnotherTxId));

        // then
        UNIT_ASSERT(rebuilt);
        UNIT_ASSERT_VALUES_EQUAL(rebuilt->ObjectsSize(), 3u);
        CheckObject(rebuilt->GetObjects(1), "/Root/orders/by_name", 43, NSchemeShard::TxDropTableIndex);
        CheckObject(rebuilt->GetObjects(2), "/Root/orders/by_name", 60, NSchemeShard::TxMoveTableIndex);
        UNIT_ASSERT_VALUES_EQUAL(rebuilt->GetObjects(2).GetSourcePath(), "/Root/orders/__ydb_rebuild_560");
        UNIT_ASSERT(!failed);
    }

    Y_UNIT_TEST(ShouldKeepInitialScanWhenItIsFinishedBeforeDescription) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpCreateCdcStream, MakeTable(42, 5, AnotherTxId));
        auto& requested = *change.MutableTxEvent()->MutableModifyScheme()->MutableCreateCdcStream()
            ->MutableStreamDescription();
        requested.SetName("changes");
        requested.SetState(NKikimrSchemeOp::ECdcStreamStateScan);

        // when
        const auto txEvent = Complete(
            std::move(change), MakeTableWithStream(6, NKikimrSchemeOp::ECdcStreamStateReady));

        // then
        UNIT_ASSERT(txEvent);
        UNIT_ASSERT_VALUES_EQUAL(txEvent->ObjectsSize(), 2u);
        const auto& stream = txEvent->GetObjects(0).GetDescription().GetTable().GetCdcStreams(0);
        UNIT_ASSERT(stream.GetState() == NKikimrSchemeOp::ECdcStreamStateScan);
        CheckObject(txEvent->GetObjects(1), "/Root/orders/changes", 50, NSchemeShard::TxCreateCdcStream);
        UNIT_ASSERT(!txEvent->GetObjects(1).GetIsServiceStream());
    }

    Y_UNIT_TEST(ShouldMarkStreamAsServiceWhenReplicationOwnsIt) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpCreateCdcStream, MakeTable(42, 5, AnotherTxId));
        change.MutableTxEvent()->MutableModifyScheme()->MutableCreateCdcStream()
            ->MutableStreamDescription()->SetName("changes");
        auto after = MakeTableWithStream(6, NKikimrSchemeOp::ECdcStreamStateReady);
        auto& attribute = *after.MutablePathDescription()->MutableTable()->MutableCdcStreams(0)->AddUserAttributes();
        attribute.SetKey("__async_replication");
        attribute.SetValue("{}");

        // when
        const auto txEvent = Complete(std::move(change), after);

        // then
        UNIT_ASSERT(txEvent);
        UNIT_ASSERT(txEvent->GetObjects(1).GetIsServiceStream());
    }

    Y_UNIT_TEST(ShouldRecordStreamWhenItIsDisabledOrDropped) {
        // given
        const auto before = MakeTableWithStream(5, NKikimrSchemeOp::ECdcStreamStateReady);
        auto alter = MakeChange(NKikimrSchemeOp::ESchemeOpAlterCdcStream, before);
        alter.MutableTxEvent()->MutableModifyScheme()->MutableAlterCdcStream()->SetStreamName("changes");
        auto drop = MakeChange(NKikimrSchemeOp::ESchemeOpDropCdcStream, before);
        drop.MutableTxEvent()->MutableModifyScheme()->MutableDropCdcStream()->AddStreamName("changes");

        // when
        const auto altered = Complete(
            std::move(alter), MakeTableWithStream(6, NKikimrSchemeOp::ECdcStreamStateDisabled));
        const auto dropped = Complete(std::move(drop), MakeTable(42, 6, AnotherTxId));

        // then
        UNIT_ASSERT(altered);
        CheckObject(altered->GetObjects(1), "/Root/orders/changes", 50, NSchemeShard::TxAlterCdcStream);
        UNIT_ASSERT(dropped);
        CheckObject(dropped->GetObjects(1), "/Root/orders/changes", 50, NSchemeShard::TxDropCdcStream);
    }

    Y_UNIT_TEST(ShouldRecordAlterWhenCreateReplacesExistingObject) {
        // given
        const auto before = MakeObject(NKikimrSchemeOp::EPathTypeExternalDataSource, 5, AnotherTxId);
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpCreateExternalDataSource, before);

        // when
        const auto txEvent = Complete(
            std::move(change), MakeObject(NKikimrSchemeOp::EPathTypeExternalDataSource, 6, AnotherTxId));

        // then
        UNIT_ASSERT(txEvent);
        CheckObject(txEvent->GetObjects(0), "/Root/orders", 42, NSchemeShard::TxAlterExternalDataSource);
    }

    Y_UNIT_TEST(ShouldRecordCreatedDirectoriesBeforeObject) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpCreateTable, std::nullopt);
        auto directory = ParseDdlObject(MakeObject(NKikimrSchemeOp::EPathTypeDir, 1, TxId));
        directory.Object.SetPath("/Root/shop");
        TVector<std::optional<TDdlObject>> objectsAfter = {ParseDdlObject(MakeTable(43, 1, TxId))};

        // when
        const auto txEvent = CompleteTxEvent(std::move(change), std::move(objectsAfter), {directory}, Now);

        // then
        UNIT_ASSERT(txEvent);
        UNIT_ASSERT_VALUES_EQUAL(txEvent->ObjectsSize(), 2u);
        CheckObject(txEvent->GetObjects(0), "/Root/shop", 42, NSchemeShard::TxMkDir);
        CheckObject(txEvent->GetObjects(1), "/Root/orders", 43, NSchemeShard::TxCreateTable);
    }

    Y_UNIT_TEST(ShouldRecordSourceWhenTableIsMoved) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpMoveTable, MakeTable(42, 5, AnotherTxId));
        change.AddTargets()->SetPath("/Root/archive");
        auto moved = MakeTable(60, 1, TxId);
        moved.SetPath("/Root/archive");
        TVector<std::optional<TDdlObject>> objectsAfter = {std::nullopt, ParseDdlObject(moved)};

        // when
        const auto txEvent = CompleteTxEvent(std::move(change), std::move(objectsAfter), {}, Now);

        // then
        UNIT_ASSERT(txEvent);
        UNIT_ASSERT_VALUES_EQUAL(txEvent->ObjectsSize(), 1u);
        const auto& object = txEvent->GetObjects(0);
        CheckObject(object, "/Root/archive", 60, NSchemeShard::TxMoveTable);
        UNIT_ASSERT_VALUES_EQUAL(object.GetSourcePath(), "/Root/orders");
        UNIT_ASSERT_VALUES_EQUAL(object.GetSourcePathId().GetLocalId(), 42u);
        UNIT_ASSERT(object.GetDescription().HasTable());
    }

    Y_UNIT_TEST(ShouldNotRecordColumnBuildWhenColumnIsNotAdded) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpApplyIndexBuild, MakeTable(42, 5, AnotherTxId));
        change.MutableTxEvent()->MutableModifyScheme()->MutableInitiateColumnBuild()->add_column()
            ->SetColumnName("status");
        const auto failedChange = change;
        auto after = MakeTable(42, 6, AnotherTxId);
        after.MutablePathDescription()->MutableTable()->AddColumns()->SetName("status");

        // when
        const auto applied = Complete(std::move(change), after);
        const auto failed = Complete(failedChange, MakeTable(42, 6, AnotherTxId));

        // then
        UNIT_ASSERT(applied);
        UNIT_ASSERT(!failed);
    }

    Y_UNIT_TEST(ShouldNotRecordNotNullWhenValidationFails) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpAlterTable, MakeTable(42, 5, AnotherTxId));
        auto& requested = *change.MutableTxEvent()->MutableModifyScheme()->MutableAlterTable()->AddColumns();
        requested.SetName("name");
        requested.SetNotNull(true);
        auto after = MakeTable(42, 7, AnotherTxId);
        after.MutablePathDescription()->MutableTable()->AddColumns()->SetName("name");

        // when
        const auto txEvent = Complete(std::move(change), after);

        // then
        UNIT_ASSERT(!txEvent);
    }

    Y_UNIT_TEST(ShouldNotRecordColumnBuildWhenTableIsDroppedAfterIt) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpApplyIndexBuild, MakeTable(42, 5, AnotherTxId));
        change.MutableTxEvent()->MutableModifyScheme()->MutableInitiateColumnBuild()->add_column()
            ->SetColumnName("status");

        // when
        const auto txEvent = Complete(std::move(change), std::nullopt);

        // then
        UNIT_ASSERT(!txEvent);
    }

    Y_UNIT_TEST(ShouldNotRecordIndexWhenItsBuildIsRejected) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpApplyIndexBuild, MakeTable(42, 5, AnotherTxId));
        change.MutableTxEvent()->MutableModifyScheme()->MutableApplyIndexBuild()->SetIndexName("by_name");
        auto after = MakeIndexedTable(42, 6, AnotherTxId);
        after.MutablePathDescription()->MutableTable()->MutableTableIndexes(0)
            ->SetState(NKikimrSchemeOp::EIndexStateWriteOnly);

        // when
        const auto txEvent = Complete(std::move(change), after);

        // then
        UNIT_ASSERT(!txEvent);
    }

    Y_UNIT_TEST(ShouldRecordOldTableWhenAnotherOneReplacesIt) {
        // given
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpDropTable, MakeTable(42, 5, AnotherTxId));

        // when
        const auto txEvent = Complete(std::move(change), MakeTable(60, 1, TxId));

        // then
        UNIT_ASSERT(txEvent);
        UNIT_ASSERT_VALUES_EQUAL(txEvent->ObjectsSize(), 1u);
        CheckObject(txEvent->GetObjects(0), "/Root/orders", 42, NSchemeShard::TxDropTable);
        UNIT_ASSERT(!txEvent->GetObjects(0).HasVersion());
    }

    Y_UNIT_TEST(ShouldNotRecordStreamWhenItIsDroppedAfterCreation) {
        // given
        const auto before = MakeTableWithStream(5, NKikimrSchemeOp::ECdcStreamStateReady);
        auto change = MakeChange(NKikimrSchemeOp::ESchemeOpCreateCdcStream, before);
        change.MutableTxEvent()->MutableModifyScheme()->MutableCreateCdcStream()
            ->MutableStreamDescription()->SetName("changes");

        // when
        const auto txEvent = Complete(std::move(change), MakeTable(42, 6, AnotherTxId));

        // then
        UNIT_ASSERT(!txEvent);
    }
}

}
