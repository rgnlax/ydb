#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/scheme/protos/pathid.pb.h>
#include <ydb/core/tx/ddl_gateway/journal/resync_list.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDdlGateway {

namespace {

using NKikimrScheme::TTxEventObject;

TTxEventObject MakeObject(
    ui64 localPathId,
    const TString& path,
    NKikimrSchemeOp::EPathType pathType = NKikimrSchemeOp::EPathTypeTable)
{
    TTxEventObject object;
    object.MutablePathId()->SetOwnerId(41);
    object.MutablePathId()->SetLocalId(localPathId);
    object.SetPath(path);
    object.SetPathType(pathType);
    return object;
}

TTxEventObject MakeChange(ui64 localPathId, const TString& path, NSchemeShard::ETxType txType) {
    auto change = MakeObject(localPathId, path);
    change.SetTxType(static_cast<ui32>(txType));
    return change;
}

NKikimrDdlGateway::TDdlIntent MakeRename(const TTxEventObject& before, const TString& newPath) {
    NKikimrDdlGateway::TDdlIntent intent;
    auto& change = *intent.AddChanges();
    auto& source = *change.AddTargets();
    source.SetPath(before.GetPath());
    *source.MutableObjectBefore() = before;
    change.AddTargets()->SetPath(newPath);
    return intent;
}

TVector<TString> GetPaths(const TResyncList& list) {
    TVector<TString> paths;
    for (const auto& path : list) {
        paths.push_back(path.GetPath());
    }
    return paths;
}

}

Y_UNIT_TEST_SUITE(TResyncListTest) {
    Y_UNIT_TEST(ShouldPutParentFirstAndDependentObjectLast) {
        // given
        const TVector<TTxEventObject> listed = {
            MakeObject(5, "/Root/a_view", NKikimrSchemeOp::EPathTypeView),
            MakeObject(4, "/Root/shop/orders"),
            MakeObject(3, "/Root/shop", NKikimrSchemeOp::EPathTypeDir),
        };

        // when
        const auto list = MakeResyncList(listed, {}, {});

        // then
        const TVector<TString> expected = {"/Root/shop", "/Root/shop/orders", "/Root/a_view"};
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), expected);
    }

    Y_UNIT_TEST(ShouldFollowRecordedChangesWhenDdlsFinishDuringListing) {
        // given
        const TVector<TTxEventObject> listed = {MakeObject(42, "/Root/orders"), MakeObject(43, "/Root/draft")};
        auto moved = MakeChange(60, "/Root/archive", NSchemeShard::TxMoveTable);
        moved.MutableSourcePathId()->SetOwnerId(41);
        moved.MutableSourcePathId()->SetLocalId(42);
        const TVector<TTxEventObject> changes = {
            MakeChange(44, "/Root/parts", NSchemeShard::TxCreateTable),
            MakeChange(43, "/Root/draft", NSchemeShard::TxDropTable),
            moved,
        };

        // when
        const auto list = MakeResyncList(listed, changes, {});

        // then
        const TVector<TString> expected = {"/Root/archive", "/Root/parts"};
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), expected);
    }

    Y_UNIT_TEST(ShouldKeepOldTableWhenItsRenameIsStillRunning) {
        // given
        const auto before = MakeObject(42, "/Root/orders");
        const TVector<TTxEventObject> listed = {MakeObject(60, "/Root/archive")};

        // when
        const auto list = MakeResyncList(listed, {}, {MakeRename(before, "/Root/archive")});

        // then
        UNIT_ASSERT_VALUES_EQUAL(list.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(list[0].GetPath(), "/Root/orders");
        UNIT_ASSERT_VALUES_EQUAL(list[0].GetPathId().GetLocalId(), 42u);
    }

    Y_UNIT_TEST(ShouldKeepBothTablesWhenRunningRenameReplacesDestination) {
        // given
        const auto draft = MakeObject(50, "/Root/draft");
        const auto replaced = MakeObject(42, "/Root/orders");
        auto rename = MakeRename(draft, "/Root/orders");
        *rename.MutableChanges(0)->MutableTargets(1)->MutableObjectBefore() = replaced;
        const TVector<TTxEventObject> listed = {MakeObject(60, "/Root/orders")};

        // when
        const auto list = MakeResyncList(listed, {}, {rename});

        // then
        UNIT_ASSERT_VALUES_EQUAL(list.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(list[0].GetPathId().GetLocalId(), 50u);
        UNIT_ASSERT_VALUES_EQUAL(list[1].GetPathId().GetLocalId(), 42u);
    }

    Y_UNIT_TEST(ShouldNotListPartsOfTable) {
        // given
        auto index = MakeChange(43, "/Root/orders/by_name", NSchemeShard::TxCreateTableIndex);
        index.SetPathType(NKikimrSchemeOp::EPathTypeTableIndex);
        index.SetParentPathType(NKikimrSchemeOp::EPathTypeTable);

        // when
        const auto list = MakeResyncList({MakeObject(42, "/Root/orders")}, {index}, {});

        // then
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), TVector<TString>{"/Root/orders"});
    }
}

}
