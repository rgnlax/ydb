#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/import.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_intent.h>
#include <ydb/core/tx/replication/scheme_events/operation_rules.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <google/protobuf/descriptor.h>

#include <util/generic/algorithm.h>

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

NKikimrSchemeOp::TModifyScheme MakePublishedDdl(NKikimrSchemeOp::EOperationType operationType) {
    auto modifyScheme = MakeModifyScheme(operationType);
    switch (operationType) {
        case NKikimrSchemeOp::ESchemeOpMkDir:
            modifyScheme.MutableMkDir()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpCreateTable:
            modifyScheme.MutableCreateTable()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpCreateIndexedTable:
            modifyScheme.MutableCreateIndexedTable()->MutableTableDescription()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables:
            modifyScheme.MutableCreateConsistentCopyTables()->AddCopyTableDescriptions()->SetDstPath("/Root/orders");
            break;
        case NKikimrSchemeOp::ESchemeOpAlterTable:
            modifyScheme.MutableAlterTable()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpTruncateTable:
            modifyScheme.MutableTruncateTable()->SetTableName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpMoveTable:
            modifyScheme.MutableMoveTable()->SetSrcPath("/Root/draft");
            modifyScheme.MutableMoveTable()->SetDstPath("/Root/orders");
            break;
        case NKikimrSchemeOp::ESchemeOpApplyIndexBuild:
            modifyScheme.MutableApplyIndexBuild()->SetTablePath("/Root/orders");
            break;
        case NKikimrSchemeOp::ESchemeOpMoveIndex:
            modifyScheme.MutableMoveIndex()->SetTablePath("/Root/orders");
            break;
        case NKikimrSchemeOp::ESchemeOpDropIndex:
            modifyScheme.MutableDropIndex()->SetTableName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpCreateCdcStream:
            modifyScheme.MutableCreateCdcStream()->SetTableName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpAlterCdcStream:
            modifyScheme.MutableAlterCdcStream()->SetTableName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpDropCdcStream:
            modifyScheme.MutableDropCdcStream()->SetTableName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpCreatePersQueueGroup:
            modifyScheme.MutableCreatePersQueueGroup()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup:
            modifyScheme.MutableAlterPersQueueGroup()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpCreateResourcePool:
        case NKikimrSchemeOp::ESchemeOpAlterResourcePool:
            modifyScheme.MutableCreateResourcePool()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpCreateSequence:
        case NKikimrSchemeOp::ESchemeOpAlterSequence:
            modifyScheme.MutableSequence()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpCreateKesus:
        case NKikimrSchemeOp::ESchemeOpAlterKesus:
            modifyScheme.MutableKesus()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpCreateReplication:
        case NKikimrSchemeOp::ESchemeOpCreateTransfer:
            modifyScheme.MutableReplication()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpAlterReplication:
        case NKikimrSchemeOp::ESchemeOpAlterTransfer:
            modifyScheme.MutableAlterReplication()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpCreateExternalTable:
            modifyScheme.MutableCreateExternalTable()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpCreateExternalDataSource:
            modifyScheme.MutableCreateExternalDataSource()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpCreateView:
            modifyScheme.MutableCreateView()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpCreateSecret:
            modifyScheme.MutableCreateSecret()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpAlterSecret:
            modifyScheme.MutableAlterSecret()->SetName("orders");
            break;
        case NKikimrSchemeOp::ESchemeOpCreateStreamingQuery:
        case NKikimrSchemeOp::ESchemeOpAlterStreamingQuery:
            modifyScheme.MutableCreateStreamingQuery()->SetName("orders");
            break;
        default:
            modifyScheme.MutableDrop()->SetName("orders");
            break;
    }
    return modifyScheme;
}

}

Y_UNIT_TEST_SUITE(TDdlIntentTest) {
    Y_UNIT_TEST(ShouldFindLocationOfEveryNamedObject) {
        // given
        auto moveTable = MakeModifyScheme(NKikimrSchemeOp::ESchemeOpMoveTable);
        moveTable.ClearWorkingDir();
        moveTable.MutableMoveTable()->SetSrcPath("/Root/shop/draft");
        moveTable.MutableMoveTable()->SetDstPath("/Root/archive/orders");
        NKikimrDdlGateway::TEvForwardDdl import;
        import.MutableCreateImport()->SetDatabaseName("/Root/shop");

        // when
        const auto moveLocation = FindDdlLocation(MakeRequest({moveTable}));
        const auto importLocation = FindDdlLocation(import);

        // then
        const TVector<TString> movedTables = {"/Root/shop/draft", "/Root/archive/orders"};
        UNIT_ASSERT_VALUES_EQUAL(moveLocation.Objects, movedTables);
        UNIT_ASSERT(moveLocation.Directories.empty());
        UNIT_ASSERT_VALUES_EQUAL(importLocation.Directories, TVector<TString>{"/Root/shop"});
    }

    Y_UNIT_TEST(ShouldNotFindLocationWhenObjectIsGivenById) {
        // given
        auto dropTable = MakeModifyScheme(NKikimrSchemeOp::ESchemeOpDropTable);
        dropTable.ClearWorkingDir();
        dropTable.MutableDrop()->SetId(42);

        // when
        const auto location = FindDdlLocation(MakeRequest({dropTable}));

        // then
        UNIT_ASSERT(location.Directories.empty());
        UNIT_ASSERT(location.Objects.empty());
    }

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

    Y_UNIT_TEST(ShouldMoveRebuiltIndexWhenIndexIsRebuilt) {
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
        const auto& modifyScheme = intent.GetChanges(0).GetTxEvent().GetModifyScheme();
        UNIT_ASSERT(modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpMoveIndex);
        UNIT_ASSERT_VALUES_EQUAL(modifyScheme.GetMoveIndex().GetSrcPath(), "__ydb_rebuild_560");
        UNIT_ASSERT_VALUES_EQUAL(modifyScheme.GetMoveIndex().GetDstPath(), "by_name");
        UNIT_ASSERT_VALUES_EQUAL(GetExclusivePaths(intent), TVector<TString>{"/Root/orders"});
    }

    Y_UNIT_TEST(ShouldNeedResyncWhenBackupCollectionIsRestored) {
        // given
        auto restore = MakeModifyScheme(NKikimrSchemeOp::ESchemeOpRestoreBackupCollection);
        restore.MutableRestoreBackupCollection()->SetName("nightly");

        // when
        const auto restoreIntent = MakeDdlIntent(MakeRequest({restore}), MakeDatabase());
        const auto tableIntent = MakeDdlIntent(
            MakeRequest({MakePublishedDdl(NKikimrSchemeOp::ESchemeOpCreateTable)}), MakeDatabase());

        // then
        UNIT_ASSERT(restoreIntent.GetNeedsResync());
        UNIT_ASSERT(!tableIntent.GetNeedsResync());
    }

    Y_UNIT_TEST(ShouldNeedResyncWhenTablesAreImported) {
        // given
        NKikimrDdlGateway::TEvForwardDdl request;
        request.SetSchemeShardId(SchemeShardId);
        request.MutableCreateImport()->SetTxId(TxId);

        // when
        const auto intent = MakeDdlIntent(request, MakeDatabase());

        // then
        UNIT_ASSERT(intent.GetNeedsResync());
        UNIT_ASSERT(intent.GetIsLongOperation());
        UNIT_ASSERT_VALUES_EQUAL(intent.ChangesSize(), 0u);
    }

    Y_UNIT_TEST(ShouldKeepColumnWhenItIsAddedWithDefault) {
        // given
        NKikimrDdlGateway::TEvForwardDdl request;
        auto& settings = *request.MutableCreateIndexBuild()->MutableSettings();
        settings.set_source_path("/Root/orders");
        settings.mutable_column_build_operation()->add_column()->SetColumnName("status");

        // when
        const auto intent = MakeDdlIntent(request, MakeDatabase());

        // then
        const auto& modifyScheme = intent.GetChanges(0).GetTxEvent().GetModifyScheme();
        UNIT_ASSERT(modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpApplyIndexBuild);
        UNIT_ASSERT(!modifyScheme.GetApplyIndexBuild().HasIndexName());
        UNIT_ASSERT_VALUES_EQUAL(modifyScheme.GetInitiateColumnBuild().column(0).GetColumnName(), "status");
    }

    Y_UNIT_TEST(ShouldLockTableWhenSettingsOfItsIndexAreAltered) {
        // given
        auto modifyScheme = MakeModifyScheme(NKikimrSchemeOp::ESchemeOpAlterTable);
        modifyScheme.SetWorkingDir("/Root/orders/by_name");
        modifyScheme.MutableAlterTable()->SetName("indexImplTable");

        // when
        const auto intent = MakeDdlIntent(MakeRequest({modifyScheme}), MakeDatabase());

        // then
        UNIT_ASSERT_VALUES_EQUAL(intent.GetChanges(0).TargetsSize(), 2u);
        const TVector<TString> expected = {
            "/Root/orders/by_name",
            "/Root/orders/by_name/indexImplTable",
            "/Root/orders",
        };
        UNIT_ASSERT_VALUES_EQUAL(GetExclusivePaths(intent), expected);
    }

    Y_UNIT_TEST(ShouldFindObjectWhenOperationIsPublished) {
        const auto& operationTypes = *NKikimrSchemeOp::EOperationType_descriptor();
        for (int index = 0; index < operationTypes.value_count(); ++index) {
            // given
            const auto operationType = static_cast<NKikimrSchemeOp::EOperationType>(
                operationTypes.value(index)->number());
            const auto* rule = NReplication::NSchemeEvents::FindOperationRule(static_cast<ui32>(operationType));
            if (!rule || rule->Rule != NReplication::NSchemeEvents::EOperationRule::Publish) {
                continue;
            }
            const auto request = MakeRequest({MakePublishedDdl(operationType)});

            // when
            const auto paths = GetExclusivePaths(MakeDdlIntent(request, MakeDatabase()));

            // then
            UNIT_ASSERT_C(
                Find(paths, "/Root/orders") != paths.end(),
                NKikimrSchemeOp::EOperationType_Name(operationType) << " has no object to describe");
        }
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
