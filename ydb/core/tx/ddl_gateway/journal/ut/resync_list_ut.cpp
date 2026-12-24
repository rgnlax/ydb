#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/protos/pathid.pb.h>
#include <ydb/core/tx/ddl_gateway/journal/resync_list.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/builder.h>

#include <optional>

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

NKikimrDdlGateway::TDdlIntent MakeDdl(
    NKikimrSchemeOp::EOperationType operationType,
    const TVector<std::pair<TString, std::optional<TTxEventObject>>>& pathToObjectBefore)
{
    NKikimrDdlGateway::TDdlIntent intent;
    auto& change = *intent.AddChanges();
    change.MutableTxEvent()->MutableModifyScheme()->SetOperationType(operationType);
    for (const auto& [path, before] : pathToObjectBefore) {
        auto& target = *change.AddTargets();
        target.SetPath(path);
        if (before) {
            *target.MutableObjectBefore() = *before;
        }
    }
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
        const TVector<TTxEventObject> listed = {
            MakeObject(5, "/Root/a_view", NKikimrSchemeOp::EPathTypeView),
            MakeObject(4, "/Root/shop/orders"),
            MakeObject(3, "/Root/shop", NKikimrSchemeOp::EPathTypeDir),
        };

        // when
        const auto list = MakeResyncList("/Root", listed, {});

        // then
        const TVector<TString> expected = {"/Root/shop:3", "/Root/shop/orders:4", "/Root/a_view:5"};
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), expected);
    }

    Y_UNIT_TEST(ShouldReturnOldTableWhenItIsRenamedTwiceDuringListing) {
        // given
        const auto orders = MakeObject(42, "/Root/orders");
        const auto archive = MakeObject(60, "/Root/archive");
        const TVector<TTxEventObject> listed = {MakeObject(70, "/Root/old_archive")};
        const TVector<NKikimrDdlGateway::TDdlIntent> ddls = {
            MakeDdl(NKikimrSchemeOp::ESchemeOpMoveTable, {{"/Root/orders", orders}, {"/Root/archive", std::nullopt}}),
            MakeDdl(NKikimrSchemeOp::ESchemeOpMoveTable, {{"/Root/archive", archive}, {"/Root/old_archive", std::nullopt}}),
        };

        // when
        const auto list = MakeResyncList("/Root", listed, ddls);

        // then
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), TVector<TString>{"/Root/orders:42"});
    }

    Y_UNIT_TEST(ShouldReturnBothTablesWhenRenameReplacesDestination) {
        // given
        const auto orders = MakeObject(42, "/Root/orders");
        const auto draft = MakeObject(50, "/Root/draft");
        const TVector<TTxEventObject> listed = {MakeObject(60, "/Root/orders")};
        auto ddl = MakeDdl(NKikimrSchemeOp::ESchemeOpDropTable, {{"/Root/orders", orders}});
        *ddl.AddChanges() = MakeDdl(
            NKikimrSchemeOp::ESchemeOpMoveTable, {{"/Root/draft", draft}, {"/Root/orders", orders}}).GetChanges(0);

        // when
        const auto list = MakeResyncList("/Root", listed, {ddl});

        // then
        const TVector<TString> expected = {"/Root/draft:50", "/Root/orders:42"};
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), expected);
    }

    Y_UNIT_TEST(ShouldReturnDroppedDirectoryWithItsTable) {
        // given
        const auto shop = MakeObject(3, "/Root/shop", NKikimrSchemeOp::EPathTypeDir);
        const TVector<NKikimrDdlGateway::TDdlIntent> ddls = {
            MakeDdl(NKikimrSchemeOp::ESchemeOpDropTable, {{"/Root/shop/orders", MakeObject(4, "/Root/shop/orders")}}),
            MakeDdl(NKikimrSchemeOp::ESchemeOpRmDir, {{"/Root/shop", shop}}),
        };

        // when
        const auto list = MakeResyncList("/Root", {}, ddls);

        // then
        const TVector<TString> expected = {"/Root/shop:3", "/Root/shop/orders:4"};
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), expected);
    }

    Y_UNIT_TEST(ShouldKeepListWhenDdlsDoNotMoveOrDropObjects) {
        // given
        const auto orders = MakeObject(42, "/Root/orders");
        const TVector<TTxEventObject> listed = {MakeObject(9, "/Root/orders")};
        const TVector<NKikimrDdlGateway::TDdlIntent> ddls = {
            MakeDdl(NKikimrSchemeOp::ESchemeOpApplyIndexBuild, {{"/Root/orders", orders}}),
            MakeDdl(NKikimrSchemeOp::ESchemeOpModifyACL, {
                {"/Root", MakeObject(1, "/Root", NKikimrSchemeOp::EPathTypeDir)}}),
        };

        // when
        const auto list = MakeResyncList("/Root", listed, ddls);

        // then
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), TVector<TString>{"/Root/orders:9"});
    }

    Y_UNIT_TEST(ShouldNotListSequenceOfTableWhenItIsDropped) {
        // given
        const TVector<TTxEventObject> listed = {MakeObject(42, "/Root/orders")};
        const auto sequence = MakeObject(43, "/Root/orders/ids", NKikimrSchemeOp::EPathTypeSequence);
        const auto ddl = MakeDdl(NKikimrSchemeOp::ESchemeOpDropSequence, {{"/Root/orders/ids", sequence}});

        // when
        const auto list = MakeResyncList("/Root", listed, {ddl});

        // then
        UNIT_ASSERT_VALUES_EQUAL(GetPaths(list), TVector<TString>{"/Root/orders:42"});
    }
}

}
