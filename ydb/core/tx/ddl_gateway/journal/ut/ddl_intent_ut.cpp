#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_intent.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDdlGateway {

namespace {

constexpr ui64 SchemeShardId = 41;
constexpr ui64 TxId = 560;

NKikimrScheme::TTxEventPath MakeDatabase() {
    NKikimrScheme::TTxEventPath database;
    database.SetPath("/Root");
    return database;
}

NKikimrDdlGateway::TEvForwardDdl MakeRequest(const TVector<NKikimrSchemeOp::TModifyScheme>& modifySchemes) {
    NKikimrDdlGateway::TEvForwardDdl request;
    request.SetSchemeShardId(SchemeShardId);
    request.MutableModifyScheme()->SetTxId(TxId);
    for (const auto& modifyScheme : modifySchemes) {
        *request.MutableModifyScheme()->AddTransaction() = modifyScheme;
    }
    return request;
}

NKikimrSchemeOp::TModifyScheme MakeModifyScheme(NKikimrSchemeOp::EOperationType operationType) {
    NKikimrSchemeOp::TModifyScheme modifyScheme;
    modifyScheme.SetWorkingDir("/Root");
    modifyScheme.SetOperationType(operationType);
    return modifyScheme;
}

}

Y_UNIT_TEST_SUITE(TDdlIntentTest) {
    Y_UNIT_TEST(ShouldFindPathWhenTableIsCreated) {
        // given
        auto modifyScheme = MakeModifyScheme(NKikimrSchemeOp::ESchemeOpCreateIndexedTable);
        modifyScheme.MutableCreateIndexedTable()->MutableTableDescription()->SetName("orders");

        // when
        const auto intent = MakeDdlIntent(MakeRequest({modifyScheme}), MakeDatabase());

        // then
        UNIT_ASSERT_VALUES_EQUAL(intent.ChangesSize(), 1u);
        const auto& change = intent.GetChanges(0);
        UNIT_ASSERT_VALUES_EQUAL(change.GetTargets(0).GetPath(), "/Root/orders");
        UNIT_ASSERT_VALUES_EQUAL(change.GetTxEvent().GetTxId(), TxId);
        UNIT_ASSERT_VALUES_EQUAL(change.GetTxEvent().GetDatabase().GetPath(), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(GetExclusivePaths(intent), TVector<TString>{"/Root/orders"});
    }

    Y_UNIT_TEST(ShouldFindPathWhenColumnTableIsCreated) {
        // given
        auto modifyScheme = MakeModifyScheme(NKikimrSchemeOp::ESchemeOpCreateColumnTable);
        modifyScheme.MutableCreateColumnTable()->SetName("metrics");

        // when
        const auto intent = MakeDdlIntent(MakeRequest({modifyScheme}), MakeDatabase());

        // then
        UNIT_ASSERT_VALUES_EQUAL(intent.GetChanges(0).GetTargets(0).GetPath(), "/Root/metrics");
    }

    Y_UNIT_TEST(ShouldKeepPathIdWhenObjectIsDroppedById) {
        // given
        auto modifyScheme = MakeModifyScheme(NKikimrSchemeOp::ESchemeOpDropTable);
        modifyScheme.MutableDrop()->SetId(7);

        // when
        const auto intent = MakeDdlIntent(MakeRequest({modifyScheme}), MakeDatabase());

        // then
        const auto& target = intent.GetChanges(0).GetTargets(0);
        UNIT_ASSERT(!target.HasPath());
        UNIT_ASSERT_VALUES_EQUAL(target.GetPathId().GetOwnerId(), SchemeShardId);
        UNIT_ASSERT_VALUES_EQUAL(target.GetPathId().GetLocalId(), 7u);
    }

    Y_UNIT_TEST(ShouldNotKeepSecretWhenUserIsCreated) {
        // given
        auto modifyScheme = MakeModifyScheme(NKikimrSchemeOp::ESchemeOpAlterLogin);
        auto& createUser = *modifyScheme.MutableAlterLogin()->MutableCreateUser();
        createUser.SetUser("user27");
        createUser.SetPassword("password27");

        // when
        const auto intent = MakeDdlIntent(MakeRequest({modifyScheme}), MakeDatabase());

        // then
        UNIT_ASSERT(!intent.SerializeAsString().Contains("password27"));
        UNIT_ASSERT_GT(intent.GetChanges(0).GetTxEvent().ClearedFieldsSize(), 0u);
    }

    Y_UNIT_TEST(ShouldNotRecordPartitionSplit) {
        // given
        const auto modifyScheme = MakeModifyScheme(NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions);

        // when
        const auto intent = MakeDdlIntent(MakeRequest({modifyScheme}), MakeDatabase());

        // then
        UNIT_ASSERT_VALUES_EQUAL(intent.ChangesSize(), 0u);
    }

    Y_UNIT_TEST(ShouldNameIndexToApplyWhenIndexIsBuilt) {
        // given
        NKikimrDdlGateway::TEvForwardDdl request;
        request.SetSchemeShardId(SchemeShardId);
        auto& createIndexBuild = *request.MutableCreateIndexBuild();
        createIndexBuild.SetTxId(TxId);
        createIndexBuild.MutableSettings()->set_source_path("/Root/orders");
        createIndexBuild.MutableSettings()->mutable_index()->set_name("by_name");

        // when
        const auto intent = MakeDdlIntent(request, MakeDatabase());

        // then
        const auto& modifyScheme = intent.GetChanges(0).GetTxEvent().GetModifyScheme();
        UNIT_ASSERT(modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpApplyIndexBuild);
        UNIT_ASSERT_VALUES_EQUAL(modifyScheme.GetApplyIndexBuild().GetIndexName(), "by_name");
        UNIT_ASSERT_VALUES_EQUAL(intent.GetChanges(0).GetTargets(0).GetPath(), "/Root/orders");
        UNIT_ASSERT(intent.GetIsLongOperation());
    }

    Y_UNIT_TEST(ShouldNotNameLiveIndexWhenItIsRebuilt) {
        // given
        NKikimrDdlGateway::TEvForwardDdl request;
        auto& createIndexBuild = *request.MutableCreateIndexBuild();
        createIndexBuild.SetTxId(TxId);
        createIndexBuild.MutableSettings()->set_source_path("/Root/orders");
        createIndexBuild.MutableSettings()->set_is_rebuild(true);
        createIndexBuild.MutableSettings()->mutable_index()->set_name("by_name");

        // when
        const auto intent = MakeDdlIntent(request, MakeDatabase());

        // then
        const auto& applyIndexBuild = intent.GetChanges(0).GetTxEvent().GetModifyScheme().GetApplyIndexBuild();
        UNIT_ASSERT_VALUES_EQUAL(applyIndexBuild.GetIndexName(), "__ydb_rebuild_560");
    }

    Y_UNIT_TEST(ShouldAddWorkingDirWhenPoolIsAltered) {
        // given
        auto modifyScheme = MakeModifyScheme(NKikimrSchemeOp::ESchemeOpAlterResourcePool);
        modifyScheme.SetWorkingDir("/Root/.metadata/workload_manager/pools");
        modifyScheme.MutableCreateResourcePool()->SetName("pool27");

        // when
        const auto intent = MakeDdlIntent(MakeRequest({modifyScheme}), MakeDatabase());

        // then
        UNIT_ASSERT_VALUES_EQUAL(
            intent.GetChanges(0).GetTargets(0).GetPath(), "/Root/.metadata/workload_manager/pools/pool27");
    }
}

}
