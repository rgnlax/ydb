#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/tx/ddl_gateway/public/events.h>
#include <ydb/core/tx/ddl_gateway/tablet.h>
#include <ydb/core/tx/replication/controller/dst_remover.h>
#include <ydb/core/tx/replication/controller/private_events.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/library/aws_init/aws.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/import/import.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <library/cpp/testing/hook/hook.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>

namespace NKikimr::NDdlGateway {

namespace {

Y_TEST_HOOK_BEFORE_RUN(InitAwsAPI) {
    NKikimr::InitAwsAPI();
}

Y_TEST_HOOK_AFTER_RUN(ShutdownAwsAPI) {
    NKikimr::ShutdownAwsAPI();
}

constexpr ui64 UnknownSchemeShardId = 72057594046679999ull;

struct TDdlCase {
    TString Name;
    TString Setup;
    TString Ddl;
};

TString MakeCreateTableQuery(TStringBuf name) {
    return TStringBuilder() << "CREATE TABLE `/Root/" << name << "` (id Uint64, name Utf8, PRIMARY KEY (id));";
}

TVector<TDdlCase> MakeDdlCases() {
    return {
        {"create table", "", MakeCreateTableQuery("created")},
        {
            "create table with index",
            "",
            "CREATE TABLE `/Root/created_indexed` (id Uint64, name Utf8, INDEX by_name GLOBAL ON (name), PRIMARY KEY (id));",
        },
        {
            "add column",
            MakeCreateTableQuery("column_added"),
            "ALTER TABLE `/Root/column_added` ADD COLUMN amount Uint64;",
        },
        {
            "add index",
            MakeCreateTableQuery("index_added"),
            "ALTER TABLE `/Root/index_added` ADD INDEX by_name GLOBAL ON (name);",
        },
        {
            "drop index",
            "CREATE TABLE `/Root/index_dropped` (id Uint64, name Utf8, INDEX by_name GLOBAL ON (name), PRIMARY KEY (id));",
            "ALTER TABLE `/Root/index_dropped` DROP INDEX by_name;",
        },
        {
            "set not null",
            MakeCreateTableQuery("constrained"),
            "ALTER TABLE `/Root/constrained` ALTER COLUMN name SET NOT NULL;",
        },
        {
            "add changefeed",
            MakeCreateTableQuery("changefeed_added"),
            "ALTER TABLE `/Root/changefeed_added` ADD CHANGEFEED changes WITH (MODE = 'UPDATES', FORMAT = 'JSON');",
        },
        {
            "rename table",
            MakeCreateTableQuery("renamed"),
            "ALTER TABLE `/Root/renamed` RENAME TO `/Root/renamed_new`;",
        },
        {"drop table", MakeCreateTableQuery("dropped"), "DROP TABLE `/Root/dropped`;"},
        {"create topic", "", "CREATE TOPIC `/Root/topic_created`;"},
        {
            "alter topic",
            "CREATE TOPIC `/Root/topic_altered`;",
            "ALTER TOPIC `/Root/topic_altered` SET (retention_period = Interval('PT1H'));",
        },
        {"drop topic", "CREATE TOPIC `/Root/topic_dropped`;", "DROP TOPIC `/Root/topic_dropped`;"},
        {"create resource pool", "", "CREATE RESOURCE POOL pool_created WITH (CONCURRENT_QUERY_LIMIT = 5);"},
        {
            "alter resource pool",
            "CREATE RESOURCE POOL pool_altered WITH (CONCURRENT_QUERY_LIMIT = 5);",
            "ALTER RESOURCE POOL pool_altered SET (CONCURRENT_QUERY_LIMIT = 3);",
        },
        {
            "drop resource pool",
            "CREATE RESOURCE POOL pool_dropped WITH (CONCURRENT_QUERY_LIMIT = 5);",
            "DROP RESOURCE POOL pool_dropped;",
        },
        {"create view", "", "CREATE VIEW `/Root/view_created` WITH (security_invoker = true) AS SELECT 1;"},
        {"create secret", "", "CREATE SECRET `/Root/secret_created` WITH (value = 'value');"},
        {"create user", "", "CREATE USER usercreated PASSWORD 'password';"},
        {"create group", "", "CREATE GROUP groupcreated;"},
        {
            "grant",
            "CREATE USER usergranted PASSWORD 'password';",
            "GRANT 'ydb.generic.read' ON `/Root` TO usergranted;",
        },
    };
}

class TDdlGatewayStand {
public:
    void StartGateway() {
        CreateTestBootstrapper(
            Env.GetRuntime(),
            CreateTestTabletInfo(MakeDdlGatewayID(), TTabletTypes::DdlGateway),
            &CreateDdlGateway);
        GetGatewayGeneration();
    }

    ui64 GetGatewayGeneration() {
        auto& runtime = Env.GetRuntime();
        const auto client = runtime.AllocateEdgeActor();
        NTabletPipe::TClientConfig config;
        config.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        runtime.Register(NTabletPipe::CreateClient(client, MakeDdlGatewayID(), config));
        const auto connected = runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(client);
        UNIT_ASSERT_VALUES_EQUAL(connected->Get()->Status, NKikimrProto::OK);
        return connected->Get()->Generation;
    }

    void StopCurrentGateway() {
        Env.SendAsync(MakeDdlGatewayID(), new TEvents::TEvPoison());
    }

    void SetGatewayEnabled(bool enabled) {
        Env.GetRuntime().GetAppData().FeatureFlags.SetEnableDdlGateway(enabled);
    }

    template <typename TEvResponse>
    auto SendToGateway(IEventBase* request) {
        return Env.Send<TEvResponse>(MakeDdlGatewayID(), request);
    }

    NYdb::TStatus ExecuteQuery(const TString& query) {
        NYdb::NQuery::TQueryClient client(Env.GetDriver());
        return client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
    }

    void ExecuteSetup(const TString& query) {
        const auto status = ExecuteQuery(query);
        UNIT_ASSERT_C(status.IsSuccess(), query << ": " << status.GetIssues().ToString());
    }

    NYdb::TStatus MakeDirectory(const TString& path) {
        NYdb::NScheme::TSchemeClient client(Env.GetDriver());
        return client.MakeDirectory(path).GetValueSync();
    }

    NYdb::TStatus AddIndexByTableClient(const TString& path, const TString& column) {
        NYdb::NTable::TTableClient client(Env.GetDriver());
        auto session = client.CreateSession().GetValueSync();
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
        return session.GetSession().AlterTable(
            path,
            NYdb::NTable::TAlterTableSettings().AppendAddIndexes(NYdb::NTable::TIndexDescription("by_" + column, {column}))
        ).GetValueSync();
    }

    NYdb::TStatus ImportFromS3(const TString& path) {
        NYdb::NImport::TImportClient client(Env.GetDriver());
        const auto settings = NYdb::NImport::TImportFromS3Settings()
            .Endpoint("localhost:1")
            .Bucket("bucket")
            .AccessKey("access")
            .SecretKey("secret")
            .AppendItem({"source", path});
        return client.ImportFromS3(settings).GetValueSync().Status();
    }

    void StartReplicationTableRemover(const TString& path) {
        const auto pathId = Env.GetPathId(path);
        Env.GetRuntime().Register(NReplication::NController::CreateDstRemover({
            .Parent = Env.GetSender(),
            .SchemeShardId = pathId.OwnerId,
            .Proxy = Env.GetYdbProxy(),
            .ReplicationId = 1,
            .TargetId = 1,
            .Kind = NReplication::NController::TReplication::ETargetKind::Table,
            .DstPathId = pathId,
        }));
    }

    auto WaitForReplicationTableRemover() {
        return Env.GetRuntime().GrabEdgeEvent<NReplication::NController::TEvPrivate::TEvDropDstResult>(Env.GetSender());
    }

    bool HasPath(const TString& path) {
        return Env.GetDescription(path).GetSchemeStatus() == NKikimrScheme::StatusSuccess;
    }

private:
    NReplication::NTestHelpers::TEnv<> Env;
};

}

Y_UNIT_TEST_SUITE(TDdlGatewayTest) {
    Y_UNIT_TEST(ShouldAcceptConnectionsWhenTabletIsRestarted) {
        // given
        TDdlGatewayStand stand;
        stand.StartGateway();
        const ui64 generation = stand.GetGatewayGeneration();

        // when
        stand.StopCurrentGateway();

        // then
        while (stand.GetGatewayGeneration() == generation) {
            Sleep(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_GT(stand.GetGatewayGeneration(), generation);
    }

    Y_UNIT_TEST(ShouldExecuteDdlWhenGatewayIsEnabled) {
        // given
        TDdlGatewayStand stand;
        const auto cases = MakeDdlCases();
        for (const auto& ddlCase : cases) {
            if (ddlCase.Setup) {
                stand.ExecuteSetup(ddlCase.Setup);
            }
        }
        stand.ExecuteSetup(MakeCreateTableQuery("index_added_by_table_client"));
        stand.StartGateway();
        stand.SetGatewayEnabled(true);

        for (const auto& ddlCase : cases) {
            // when
            const auto status = stand.ExecuteQuery(ddlCase.Ddl);

            // then
            UNIT_ASSERT_C(status.IsSuccess(), ddlCase.Name << ": " << status.GetIssues().ToString());
        }

        const auto directory = stand.MakeDirectory("/Root/directory");
        UNIT_ASSERT_C(directory.IsSuccess(), directory.GetIssues().ToString());
        const auto index = stand.AddIndexByTableClient("/Root/index_added_by_table_client", "name");
        UNIT_ASSERT_C(index.IsSuccess(), index.GetIssues().ToString());
        const auto import = stand.ImportFromS3("/Root/imported");
        UNIT_ASSERT_C(import.IsSuccess(), import.GetIssues().ToString());
    }

    Y_UNIT_TEST(ShouldRejectDdlWhenGatewayIsNotRunning) {
        // given
        TDdlGatewayStand stand;
        const auto cases = MakeDdlCases();
        for (const auto& ddlCase : cases) {
            if (ddlCase.Setup) {
                stand.ExecuteSetup(ddlCase.Setup);
            }
        }
        stand.ExecuteSetup(MakeCreateTableQuery("index_added_by_table_client"));
        stand.SetGatewayEnabled(true);

        for (const auto& ddlCase : cases) {
            // when
            const auto status = stand.ExecuteQuery(ddlCase.Ddl);

            // then
            UNIT_ASSERT_C(!status.IsSuccess(), ddlCase.Name << " reached SchemeShard without DdlGateway");
        }

        const auto directory = stand.MakeDirectory("/Root/directory");
        UNIT_ASSERT_VALUES_EQUAL(directory.GetStatus(), NYdb::EStatus::UNAVAILABLE);
        const auto index = stand.AddIndexByTableClient("/Root/index_added_by_table_client", "name");
        UNIT_ASSERT_VALUES_EQUAL(index.GetStatus(), NYdb::EStatus::UNAVAILABLE);
        const auto import = stand.ImportFromS3("/Root/imported");
        UNIT_ASSERT_VALUES_EQUAL(import.GetStatus(), NYdb::EStatus::UNAVAILABLE);

        UNIT_ASSERT(!stand.HasPath("/Root/created"));
        UNIT_ASSERT(!stand.HasPath("/Root/topic_created"));
        UNIT_ASSERT(!stand.HasPath("/Root/directory"));
        UNIT_ASSERT(stand.HasPath("/Root/dropped"));

        stand.StartGateway();
        for (const auto& ddlCase : cases) {
            const auto status = stand.ExecuteQuery(ddlCase.Ddl);
            UNIT_ASSERT_C(status.IsSuccess(), ddlCase.Name << ": " << status.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(ShouldRetryReplicationDdlWhenGatewayIsStartedLater) {
        // given
        TDdlGatewayStand stand;
        stand.ExecuteSetup(MakeCreateTableQuery("replica"));
        stand.SetGatewayEnabled(true);
        stand.StartReplicationTableRemover("/Root/replica");
        Sleep(TDuration::Seconds(3));
        UNIT_ASSERT(stand.HasPath("/Root/replica"));

        // when
        stand.StartGateway();

        // then
        const auto result = stand.WaitForReplicationTableRemover();
        UNIT_ASSERT_C(result->Get()->IsSuccess(), result->Get()->Error);
        UNIT_ASSERT(!stand.HasPath("/Root/replica"));
    }

    Y_UNIT_TEST(ShouldReturnSchemeShardErrorWhenDdlIsRejected) {
        // given
        TDdlGatewayStand stand;
        stand.ExecuteSetup(MakeCreateTableQuery("existing"));
        stand.ExecuteSetup(MakeCreateTableQuery("renamed"));
        stand.StartGateway();

        for (const TString query : {
                "ALTER TABLE `/Root/renamed` RENAME TO `/Root/existing`;",
            })
        {
            stand.SetGatewayEnabled(false);
            const auto direct = stand.ExecuteQuery(query);
            UNIT_ASSERT_C(!direct.IsSuccess(), query);
            UNIT_ASSERT_STRING_CONTAINS(direct.GetIssues().ToString(), "Check failed");
            stand.SetGatewayEnabled(true);

            // when
            const auto forwarded = stand.ExecuteQuery(query);

            // then
            UNIT_ASSERT_VALUES_EQUAL_C(forwarded.GetStatus(), direct.GetStatus(), query);
            UNIT_ASSERT_VALUES_EQUAL_C(forwarded.GetIssues().ToString(), direct.GetIssues().ToString(), query);
        }
    }

    Y_UNIT_TEST(ShouldReturnSchemeShardErrorWhenIndexBuildIsRejected) {
        // given
        TDdlGatewayStand stand;
        stand.ExecuteSetup(MakeCreateTableQuery("indexed"));
        const auto direct = stand.AddIndexByTableClient("/Root/indexed", "missing");
        UNIT_ASSERT(!direct.IsSuccess());
        stand.StartGateway();
        stand.SetGatewayEnabled(true);

        // when
        const auto forwarded = stand.AddIndexByTableClient("/Root/indexed", "missing");

        // then
        UNIT_ASSERT_VALUES_EQUAL(forwarded.GetStatus(), direct.GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(forwarded.GetIssues().ToString(), direct.GetIssues().ToString());
    }

    Y_UNIT_TEST(ShouldReportUnavailableWhenSchemeShardIsNotRunning) {
        // given
        TDdlGatewayStand stand;
        stand.StartGateway();
        NKikimrScheme::TEvModifySchemeTransaction ddl;
        ddl.SetTxId(1);
        ddl.SetTabletId(UnknownSchemeShardId);

        // when
        const auto response = stand.SendToGateway<TEvDdlGateway::TEvSchemeShardUnavailable>(
            new TEvDdlGateway::TEvForwardDdl(UnknownSchemeShardId, std::move(ddl)));

        // then
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetSchemeShardId(), UnknownSchemeShardId);
    }

    Y_UNIT_TEST(ShouldReportUnavailableWhenDdlIsNotRecognized) {
        // given
        TDdlGatewayStand stand;
        stand.StartGateway();
        auto request = MakeHolder<TEvDdlGateway::TEvForwardDdl>();
        request->Record.SetSchemeShardId(UnknownSchemeShardId);

        // when
        const auto response = stand.SendToGateway<TEvDdlGateway::TEvSchemeShardUnavailable>(request.Release());

        // then
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetSchemeShardId(), UnknownSchemeShardId);
    }
}

}
