#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/protos/pathid.pb.h>
#include <ydb/core/tx/ddl_gateway/journal/resync_list.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/builder.h>

#include <optional>

namespace NKikimr::NDdlGateway {

namespace {

constexpr ui64 EarlierTxId = 500;
constexpr ui64 FirstTxId = 560;
constexpr ui64 SecondTxId = 561;

TListedObject MakeObject(
    ui64 localPathId,
    const TString& path,
    ui64 createTxId = EarlierTxId,
    NKikimrSchemeOp::EPathType pathType = NKikimrSchemeOp::EPathTypeTable)
{
    TListedObject listed;
    listed.Object.MutablePathId()->SetOwnerId(41);
    listed.Object.MutablePathId()->SetLocalId(localPathId);
    listed.Object.SetPath(path);
    listed.Object.SetPathType(pathType);
    listed.CreateTxId = createTxId;
    return listed;
}

TListedObject MakeDirectory(ui64 localPathId, const TString& path, ui64 createTxId = EarlierTxId) {
    return MakeObject(localPathId, path, createTxId, NKikimrSchemeOp::EPathTypeDir);
}

void AddChange(
    NKikimrDdlGateway::TDdlIntent& intent,
    ui64 txId,
    NKikimrSchemeOp::EOperationType operationType,
    const TVector<std::optional<TListedObject>>& objectsBefore)
{
    auto& change = *intent.AddChanges();
    change.MutableTxEvent()->SetTxId(txId);
    change.MutableTxEvent()->MutableModifyScheme()->SetOperationType(operationType);
    for (const auto& before : objectsBefore) {
        auto& target = *change.AddTargets();
        if (before) {
            *target.MutableObjectBefore() = before->Object;
            target.SetCreateTxIdBefore(before->CreateTxId);
        }
    }
}

NKikimrDdlGateway::TDdlIntent MakeDdl(
    ui64 txId,
    NKikimrSchemeOp::EOperationType operationType,
    const TVector<std::optional<TListedObject>>& objectsBefore)
{
    NKikimrDdlGateway::TDdlIntent intent;
    AddChange(intent, txId, operationType, objectsBefore);
    return intent;
}

TVector<TString> GetPaths(const TResyncList& list) {
    TVector<TString> paths;
    for (const auto& path : list) {
        paths.push_back(TStringBuilder() << path.GetPath() << ":" << path.GetPathId().GetLocalId());
    }
    return paths;
}

}

Y_UNIT_TEST_SUITE(TResyncListTest) {
    Y_UNIT_TEST(ShouldPutParentFirstAndDependentObjectLast) {
        // given
        const TVector<TListedObject> listed = {
            MakeObject(5, "/Root/a_view", EarlierTxId, NKikimrSchemeOp::EPathTypeView),
            MakeObject(4, "/Root/shop/orders"),
            MakeDirectory(3, "/Root/shop"),
        };

        // when
        const auto list = MakeResyncList(listed, {});

        // then
        const TVector<TString> expected = {"/Root/shop:3", "/Root/shop/orders:4", "/Root/a_view:5"};
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), expected);
    }

    Y_UNIT_TEST(ShouldReturnOldTableWhenItIsRenamedTwiceDuringListing) {
        // given
        const TVector<TListedObject> listed = {MakeObject(70, "/Root/old_archive", SecondTxId)};
        const TVector<NKikimrDdlGateway::TDdlIntent> ddls = {
            MakeDdl(FirstTxId, NKikimrSchemeOp::ESchemeOpMoveTable, {MakeObject(42, "/Root/orders"), std::nullopt}),
            MakeDdl(SecondTxId, NKikimrSchemeOp::ESchemeOpMoveTable, {
                MakeObject(60, "/Root/archive", FirstTxId), std::nullopt}),
        };

        // when
        const auto list = MakeResyncList(listed, ddls);

        // then
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), TVector<TString>{"/Root/orders:42"});
    }

    Y_UNIT_TEST(ShouldReturnOnlyOldTableWhenNewOneTakesItsNameAfterRename) {
        // given
        const TVector<TListedObject> listed = {
            MakeObject(9, "/Root/orders", SecondTxId),
            MakeObject(60, "/Root/old_orders", FirstTxId),
        };
        const TVector<NKikimrDdlGateway::TDdlIntent> ddls = {
            MakeDdl(FirstTxId, NKikimrSchemeOp::ESchemeOpMoveTable, {MakeObject(42, "/Root/orders"), std::nullopt}),
            MakeDdl(SecondTxId, NKikimrSchemeOp::ESchemeOpCreateTable, {std::nullopt}),
        };

        // when
        const auto list = MakeResyncList(listed, ddls);

        // then
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), TVector<TString>{"/Root/orders:42"});
    }

    Y_UNIT_TEST(ShouldReturnBothTablesWhenRenameReplacesDestination) {
        // given
        const auto orders = MakeObject(42, "/Root/orders");
        const TVector<TListedObject> listed = {MakeObject(60, "/Root/orders", FirstTxId)};
        auto ddl = MakeDdl(FirstTxId, NKikimrSchemeOp::ESchemeOpDropTable, {orders});
        AddChange(ddl, FirstTxId, NKikimrSchemeOp::ESchemeOpMoveTable, {MakeObject(50, "/Root/draft"), orders});

        // when
        const auto list = MakeResyncList(listed, {ddl});

        // then
        const TVector<TString> expected = {"/Root/draft:50", "/Root/orders:42"};
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), expected);
    }

    Y_UNIT_TEST(ShouldReturnRenamedTableWhenDropOfItsDirectoryIsAlreadyRecorded) {
        // given
        const TVector<TListedObject> listed = {MakeObject(60, "/Root/archive", FirstTxId)};
        const auto ddl = MakeDdl(FirstTxId, NKikimrSchemeOp::ESchemeOpMoveTable, {
            MakeObject(42, "/Root/shop/orders"), std::nullopt});

        // when
        const auto list = MakeResyncList(listed, {ddl});

        // then
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), TVector<TString>{"/Root/shop/orders:42"});
    }

    Y_UNIT_TEST(ShouldReturnTableOfRecreatedDirectoryWhenItsCreationIsAlreadyRecorded) {
        // given
        const TVector<TListedObject> listed = {
            MakeDirectory(8, "/Root/shop"),
            MakeObject(12, "/Root/shop/new"),
        };
        const auto ddl = MakeDdl(FirstTxId, NKikimrSchemeOp::ESchemeOpRmDir, {MakeDirectory(3, "/Root/shop")});

        // when
        const auto list = MakeResyncList(listed, {ddl});

        // then
        const TVector<TString> expected = {"/Root/shop:3", "/Root/shop:8", "/Root/shop/new:12"};
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), expected);
    }

    Y_UNIT_TEST(ShouldSkipDirectoryAndTableWhenTheyAreCreatedDuringListing) {
        // given
        const TVector<TListedObject> listed = {
            MakeDirectory(9, "/Root/shop", SecondTxId),
            MakeObject(10, "/Root/shop/orders", SecondTxId),
        };
        const TVector<NKikimrDdlGateway::TDdlIntent> ddls = {
            MakeDdl(FirstTxId, NKikimrSchemeOp::ESchemeOpRmDir, {MakeDirectory(3, "/Root/shop")}),
            MakeDdl(SecondTxId, NKikimrSchemeOp::ESchemeOpCreateTable, {std::nullopt}),
        };

        // when
        const auto list = MakeResyncList(listed, ddls);

        // then
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), TVector<TString>{"/Root/shop:3"});
    }

    Y_UNIT_TEST(ShouldKeepObjectOnceWhenItsDropIsRejected) {
        // given
        const auto shop = MakeDirectory(3, "/Root/shop");
        const TVector<TListedObject> listed = {shop, MakeObject(4, "/Root/shop/orders")};
        const auto ddl = MakeDdl(FirstTxId, NKikimrSchemeOp::ESchemeOpRmDir, {shop});

        // when
        const auto list = MakeResyncList(listed, {ddl});

        // then
        const TVector<TString> expected = {"/Root/shop:3", "/Root/shop/orders:4"};
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), expected);
    }

    Y_UNIT_TEST(ShouldNotReturnOldTableWhenDdlDoesNotRemoveIt) {
        // given
        const TVector<TListedObject> listed = {MakeObject(9, "/Root/orders")};
        const auto ddl = MakeDdl(
            FirstTxId, NKikimrSchemeOp::ESchemeOpApplyIndexBuild, {MakeObject(42, "/Root/orders")});

        // when
        const auto list = MakeResyncList(listed, {ddl});

        // then
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), TVector<TString>{"/Root/orders:9"});
    }

    Y_UNIT_TEST(ShouldReturnTableWhenItsDirectoryReplacesDroppedTable) {
        // given
        const TVector<TListedObject> listed = {MakeDirectory(8, "/Root/orders"), MakeObject(12, "/Root/orders/new")};
        const auto ddl = MakeDdl(FirstTxId, NKikimrSchemeOp::ESchemeOpDropTable, {MakeObject(4, "/Root/orders")});

        // when
        const auto list = MakeResyncList(listed, {ddl});

        // then
        const TVector<TString> expected = {"/Root/orders:4", "/Root/orders:8", "/Root/orders/new:12"};
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), expected);
    }

    Y_UNIT_TEST(ShouldNotListSequenceOfTableWhenItIsDropped) {
        // given
        const TVector<TListedObject> listed = {MakeObject(42, "/Root/orders")};
        const auto ddl = MakeDdl(FirstTxId, NKikimrSchemeOp::ESchemeOpDropSequence, {
            MakeObject(43, "/Root/orders/ids", EarlierTxId, NKikimrSchemeOp::EPathTypeSequence)});

        // when
        const auto list = MakeResyncList(listed, {ddl});

        // then
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), TVector<TString>{"/Root/orders:42"});
    }

    Y_UNIT_TEST(ShouldNotListObjectOfAnotherDatabaseWhenItIsDropped) {
        // given
        auto ddl = MakeDdl(FirstTxId, NKikimrSchemeOp::ESchemeOpDropTable, {MakeObject(42, "/Root/legacy/orders")});
        ddl.MutableChanges(0)->MutableTargets(0)->MutableDatabaseBefore()->SetPath("/Root/legacy");

        // when
        const auto list = MakeResyncList({}, {ddl});

        // then
        UNIT_ASSERT(list.empty());
    }
}

}
