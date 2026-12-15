#include "public_events.h"

#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/scheme_object_events/protos/events.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_table.h>
#include <ydb/core/tx/replication/ut_helpers/test_topic.h>
#include <ydb/core/tx/replication/ut_helpers/write_topic.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/string/printf.h>

#include <optional>

namespace NKikimr::NReplication::NController {

namespace {

const TString EventsTopicPath = "/Root/.metadata/scheme_object_events";
constexpr ui64 ProducerId = 72075186224037888;

NTestHelpers::TFeatureFlags MakeFeatureFlags(bool schemeObjectEvents, bool strictAclCheck = false) {
    NTestHelpers::TFeatureFlags flags;
    flags.FeatureFlags.SetEnableSchemeObjectEvents(schemeObjectEvents);
    flags.FeatureFlags.SetEnableStrictAclCheck(strictAclCheck);
    return flags;
}

NKikimrSchemeObjectEvents::TEvent MakeEvent(ui64 seqNo, const TString& path) {
    NKikimrSchemeObjectEvents::TEvent event;
    event.SetProducerId(ProducerId);
    event.SetSeqNo(seqNo);
    auto& entity = *event.MutableEntity()->MutablePath();
    entity.SetPath(path);
    entity.MutablePathId()->SetOwnerId(ProducerId);
    entity.MutablePathId()->SetLocalId(path == "/Root/src/dir" ? 11 : 10);
    return event;
}

NTestHelpers::TFeatureFlags MakeCatalogFlags() {
    auto flags = MakeFeatureFlags(true);
    flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
    flags.FeatureFlags.SetEnableAsyncReplicationSchemaSync(true);
    return flags;
}

NKikimrSchemeObjectEvents::TEvent MakeGrantsAltered(ui64 seqNo, const TString& path, const TString& sid) {
    auto event = MakeEvent(seqNo, path);
    auto& change = *event.MutableGrantsAltered();

    NACLib::TDiffACL diff;
    diff.AddAccess(NACLib::EAccessType::Allow, NACLib::SelectRow, sid);
    change.MutableDiff()->CopyFrom(diff);

    NACLib::TACL acl;
    acl.AddAccess(NACLib::EAccessType::Allow, NACLib::SelectRow, sid);
    change.MutableAcl()->CopyFrom(acl);
    return event;
}

template <typename TPredicate>
void WaitUntil(TPredicate&& predicate, TStringBuf description) {
    const auto deadline = TInstant::Now() + TDuration::Seconds(60);
    do {
        if (predicate()) {
            return;
        }
        Sleep(TDuration::MilliSeconds(100));
    } while (TInstant::Now() < deadline);
    UNIT_FAIL("Timed out waiting for " << description);
}

class TSchemeObjectEventsEnv {
public:
    explicit TSchemeObjectEventsEnv(const NTestHelpers::TFeatureFlags& flags, bool globalConsistency = false,
            NTestHelpers::ERuntimeMode mode = NTestHelpers::ERuntimeMode::RealThreads)
        : Env(flags, true, mode)
        , TableClient(Env.GetDriver())
        , TopicClient(Env.GetDriver())
    {
        auto& runtime = Env.GetRuntime();
        if (!runtime.IsRealThreads()) {
            runtime.SetFastSimulatedTime(false);
        }
        runtime.GetAppData().ReplicationConfig.SetSchemaSyncPollIntervalSeconds(3600);
        const auto service = runtime.Register(CreateReplicationService());
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), service);

        Env.RunCall([&] {
            Env.MkDir("/Root", ".metadata");
            UNIT_ASSERT_VALUES_EQUAL(Env.CreateTopic("/Root/.metadata", *NTestHelpers::MakeTopicDescription(
                NTestHelpers::TTestTopicDescription{.Name = "scheme_object_events"})), NMsgBusProxy::MSTATUS_OK);
            Env.MkDir("/Root", "src");
        });
        UNIT_ASSERT_VALUES_EQUAL(Env.CreateTable("/Root/src", *NTestHelpers::MakeTableDescription(
            NTestHelpers::TTestTableDescription{
                .Name = "table",
                .KeyColumns = {"key"},
                .Columns = {
                    {.Name = "key", .Type = "Uint32"},
                    {.Name = "value", .Type = "Utf8"},
                },
                .ReplicationConfig = Nothing(),
            })), NMsgBusProxy::MSTATUS_OK);

        auto endpoint = Env.GetEndpoint();
        if (flags.FeatureFlags.GetEnableTopicReplication()) {
            endpoint = "[::1]" + endpoint.substr(endpoint.rfind(':'));
        }
        ExecuteSchemeQuery(Sprintf(R"(
            CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/src` AS `/Root/dst`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin"%s);
        )", endpoint.c_str(),
            globalConsistency ? R"(, CONSISTENCY_LEVEL = "GLOBAL", COMMIT_INTERVAL = Interval("PT1S"))" : ""));
    }

    void ExecuteSchemeQuery(const TString& query) {
        const auto result = Env.RunCall([&] {
            auto session = TableClient.CreateSession().ExtractValueSync();
            UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
            return session.GetSession().ExecuteSchemeQuery(query).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    NYdb::NTable::TDataQueryResult TryExecuteDataQuery(const TString& query) {
        return Env.RunCall([&] {
            auto session = TableClient.CreateSession().ExtractValueSync();
            UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
            return session.GetSession().ExecuteDataQuery(query,
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
    }

    NYdb::NTable::TDataQueryResult ExecuteDataQuery(const TString& query) {
        auto result = TryExecuteDataQuery(query);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result;
    }

    std::optional<ui64> CountRows(const TString& table) {
        const auto result = TryExecuteDataQuery(Sprintf("SELECT COUNT(*) AS cnt FROM `%s`;", table.c_str()));
        if (!result.IsSuccess()) {
            return std::nullopt;
        }
        NYdb::TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        return parser.ColumnParser("cnt").GetUint64();
    }

    std::optional<NYdb::NTopic::TConsumer> FindEventsConsumer() {
        const auto result = Env.RunCall([&] { return TopicClient.DescribeTopic(EventsTopicPath).ExtractValueSync(); });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& consumers = result.GetTopicDescription().GetConsumers();
        if (consumers.empty()) {
            return std::nullopt;
        }
        return consumers.front();
    }

    NKikimrReplication::TEvDescribeReplicationResult DescribeReplication() {
        const auto controllerId = Env.GetDescription("/Root/replication")
            .GetPathDescription().GetReplicationDescription().GetControllerId();
        auto request = MakeHolder<TEvController::TEvDescribeReplication>();
        Env.GetPathId("/Root/replication").ToProto(request->Record.MutablePathId());
        const auto result = Env.Send<TEvController::TEvDescribeReplicationResult>(controllerId, std::move(request));
        return result->Get()->Record;
    }

    bool Exists(const TString& path) {
        return Env.GetDescription(path).GetSchemeStatus() == NKikimrScheme::StatusSuccess;
    }

    bool FeedReady(const TString& path) {
        const auto result = Env.GetDescription(path);
        return result.GetSchemeStatus() == NKikimrScheme::StatusSuccess
            && result.GetPathDescription().GetCdcStreamDescription().GetState() == NKikimrSchemeOp::ECdcStreamStateReady;
    }

    void WaitForCatalog() {
        WaitUntil([&] {
            return DescribeReplication().GetSchemaSync().GetInitialRoundDone() && FindEventsConsumer().has_value()
                && Exists("/Root/dst/table");
        }, "catalog and events consumer");
    }

    void CreateSourceDir() {
        UNIT_ASSERT_VALUES_EQUAL(Env.MkDir("/Root/src", "dir"), NMsgBusProxy::MSTATUS_OK);
    }

    void RemoveSourceDir() {
        NYdb::NScheme::TSchemeClient client(Env.GetDriver());
        const auto result = client.RemoveDirectory("/Root/src/dir").ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    Ydb::StatusIds::StatusCode WriteWithExpectedTable(const TString& query, const NKikimrSchemeOp::TDirEntry& expected,
            ui64 version = 0)
    {
        auto& runtime = Env.GetRuntime();
        auto event = MakeHolder<NKqp::TEvKqp::TEvQueryRequest>();
        auto& request = *event->Record.MutableRequest();
        request.SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        request.SetType(NKikimrKqp::QUERY_TYPE_SQL_DML);
        request.SetDatabase("/Root");
        request.SetQuery(query);
        request.MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
        request.MutableTxControl()->set_commit_tx(true);
        request.MutableExpectedTable()->MutableTableId()->SetOwnerId(expected.GetSchemeshardId());
        request.MutableExpectedTable()->MutableTableId()->SetTableId(expected.GetPathId());
        request.MutableExpectedTable()->SetSchemaVersion(version);
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(edge.NodeId()), edge, event.Release()));
        return runtime.GrabEdgeEvent<NKqp::TEvKqp::TEvQueryResponse>(edge)->Get()->Record.GetYdbStatus();
    }

    bool EventsHealthy() {
        const auto report = DescribeReplication();
        return report.GetState().HasStandBy() && AnyOf(report.GetTargets(), [](const auto& target) {
            return target.GetSrcPath() == EventsTopicPath && !target.IssuesSize();
        });
    }

    auto& GetRuntime() {
        return Env.GetRuntime();
    }

    TString CreateReadingsTable() {
        WaitUntil([&] { return Exists("/Root/dst/table") && FindEventsConsumer().has_value(); }, "events consumer");
        ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/src/readings` (id Uint64 NOT NULL, PRIMARY KEY(id))
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        )");
        ExecuteDataQuery("UPSERT INTO `/Root/src/readings` (id) VALUES (10ul);");
        const TString dst = "/Root/dst/readings";
        WaitUntil([&] { return CountRows(dst) == 1; }, "first complete column snapshot");
        return dst;
    }

    auto TruncateColumnSnapshots(bool& truncatedSnapshot) {
        UNIT_ASSERT(!GetRuntime().IsRealThreads());
        return Env.GetRuntime().AddObserver<TEvYdbProxy::TEvReadColumnSnapshotResponse>(
            [&](TEvYdbProxy::TEvReadColumnSnapshotResponse::TPtr& ev) {
                auto& rows = ev->Get()->Result.Rows;
                if (rows) {
                    truncatedSnapshot = true;
                    auto truncated = NYdb::TProtoAccessor::GetProto(*rows);
                    truncated.clear_rows();
                    truncated.set_truncated(true);
                    rows.emplace(std::move(truncated));
                }
            });
    }

    void RebootController() {
        auto& runtime = Env.GetRuntime();
        const auto controller = Env.GetDescription("/Root/replication")
            .GetPathDescription().GetReplicationDescription().GetControllerId();
        const auto generation = [&] {
            const auto edge = runtime.AllocateEdgeActor();
            runtime.Send(new IEventHandle(MakeStateStorageProxyID(), edge, new TEvStateStorage::TEvLookup(controller, 0)));
            const auto info = runtime.GrabEdgeEvent<TEvStateStorage::TEvInfo>(edge);
            return info && info->Get()->Status == NKikimrProto::OK ? info->Get()->CurrentGeneration : 0;
        };
        const ui32 before = generation();
        UNIT_ASSERT(before);
        ForwardToTablet(runtime, controller, Env.GetSender(), new TEvents::TEvPoisonPill());
        WaitUntil([&] { return generation() > before; }, "controller reboot");
        InvalidateTabletResolverCache(runtime, controller);
    }

    NKikimrPQ::TPQTabletConfig TopicConfig(const TString& path) {
        return Env.GetDescription(path).GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
    }

    NKikimrSchemeOp::TDirEntry DescribeSelf(const TString& path) {
        return Env.GetDescription(path).GetPathDescription().GetSelf();
    }

    NKikimrSchemeOp::TColumnTableDescription DescribeColumnTable(const TString& path) {
        return Env.GetDescription(path).GetPathDescription().GetColumnTableDescription();
    }

    bool HasAce(const TString& path, const TString& sid) {
        NACLib::TACL acl(DescribeSelf(path).GetACL());
        return acl.HasAccess(sid);
    }

    std::optional<TString> FindUserAttribute(const TString& path, const TString& key) {
        const auto description = Env.GetDescription(path);
        for (const auto& attr : description.GetPathDescription().GetUserAttributes()) {
            if (attr.GetKey() == key) {
                return attr.GetValue();
            }
        }
        return std::nullopt;
    }

    void WriteEvent(const NKikimrSchemeObjectEvents::TEvent& event) {
        const TString data = event.SerializeAsString();
        UNIT_ASSERT(NTestHelpers::WriteTopic(Env, EventsTopicPath, std::string_view(data.data(), data.size()),
            NYdb::NTopic::ECodec::RAW));
    }

private:
    NTestHelpers::TEnv<> Env;
    NYdb::NTable::TTableClient TableClient;
    NYdb::NTopic::TTopicClient TopicClient;
};

} // anonymous namespace

Y_UNIT_TEST_SUITE(SchemeObjectEvents) {
    Y_UNIT_TEST(TargetReadsEventsTopicWithImportantConsumer) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));

        // when
        WaitUntil([&] { return env.FindEventsConsumer().has_value(); }, "events consumer");

        // then
        UNIT_ASSERT(env.FindEventsConsumer()->GetImportant());
        const auto result = env.DescribeReplication();
        const auto& targets = result.GetTargets();
        const auto events = FindIf(targets, [](const auto& target) {
            return target.GetSrcPath() == EventsTopicPath;
        });
        UNIT_ASSERT(events != targets.end());
        UNIT_ASSERT_VALUES_EQUAL(events->IssuesSize(), 0);
        UNIT_ASSERT(result.GetState().HasStandBy());
    }

    Y_UNIT_TEST(CatalogAndEventsShareOneTableTarget) {
        // given
        TSchemeObjectEventsEnv env(MakeCatalogFlags());
        env.WaitForCatalog();

        // when
        env.ExecuteSchemeQuery(R"(CREATE TABLE `/Root/src/late` (key Uint32, PRIMARY KEY (key));)");
        WaitUntil([&] { return env.Exists("/Root/dst/late"); }, "event triggers table discovery");
        UNIT_ASSERT(env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/late` (key) VALUES (10u);)").IsSuccess());

        // then
        WaitUntil([&] { return env.CountRows("/Root/dst/late") == 1u; }, "late data");
        const auto result = env.DescribeReplication();
        UNIT_ASSERT_VALUES_EQUAL_C(result.TargetsSize(), 3, result.ShortDebugString());
        UNIT_ASSERT(result.GetState().HasStandBy());
        for (const auto& target : result.GetTargets()) {
            UNIT_ASSERT_VALUES_EQUAL(target.IssuesSize(), 0);
        }
    }

    Y_UNIT_TEST(InitialChangefeedScanOnOwnedTable) {
        // given
        TSchemeObjectEventsEnv env(MakeCatalogFlags());
        env.WaitForCatalog();
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "initial data");

        // when
        env.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/src/table` ADD CHANGEFEED feed
            WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', INITIAL_SCAN = TRUE);
        )");
        WaitUntil([&] { return env.FeedReady("/Root/dst/table/feed"); }, "initial changefeed scan");
        env.RebootController();
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (20u, "new"u);)");

        // then
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 2u; }, "write with a changefeed");
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` DROP CHANGEFEED feed;");
        WaitUntil([&] { return !env.Exists("/Root/dst/table/feed"); }, "replicated drop");
        UNIT_ASSERT(env.DescribeReplication().GetState().HasStandBy());
    }

    Y_UNIT_TEST(DropThenRemoveDirectorySurvivesReboot) {
        // given
        TSchemeObjectEventsEnv env(MakeCatalogFlags());
        env.WaitForCatalog();
        env.CreateSourceDir();
        WaitUntil([&] { return env.Exists("/Root/dst/dir"); }, "directory");
        env.ExecuteSchemeQuery("CREATE TABLE `/Root/src/dir/t` (key Uint32, PRIMARY KEY (key));");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/dir/t` TO `reader@as`;");
        WaitUntil([&] { return env.HasAce("/Root/dst/dir/t", "reader@as"); }, "initial table grant");
        const auto before = env.DescribeReplication().GetSchemaSync().GetLastWalkTime().SerializeAsString();

        // when
        env.ExecuteSchemeQuery("DROP TABLE `/Root/src/dir/t`;");
        env.RemoveSourceDir();
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src` TO `marker@as`;");
        WaitUntil([&] {
            return before != env.DescribeReplication().GetSchemaSync().GetLastWalkTime().SerializeAsString();
        }, "first post-drop walk");
        env.RebootController();

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "marker@as"); }, "event after RMDIR");
        UNIT_ASSERT(!env.Exists("/Root/dst/dir"));
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplication().GetSchemaSync().GetObjectCount(), 1);
    }

    Y_UNIT_TEST(PausedLateJoinUsesCurrentSnapshotAndRetiresVanishedTable) {
        // given
        TSchemeObjectEventsEnv env(MakeCatalogFlags());
        env.WaitForCatalog();
        env.ExecuteSchemeQuery("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        WaitUntil([&] { return env.DescribeReplication().GetState().HasPaused(); }, "paused");

        // when
        env.ExecuteSchemeQuery("CREATE TABLE `/Root/src/late` (key Uint32, PRIMARY KEY (key));");
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/late` ADD COLUMN value Utf8;");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/late` (key,value) VALUES (10u, "alive"u);)");
        env.ExecuteSchemeQuery("CREATE TABLE `/Root/src/transient` (key Uint32, PRIMARY KEY (key));");
        env.ExecuteSchemeQuery("DROP TABLE `/Root/src/transient`;");
        env.ExecuteSchemeQuery("CREATE VIEW `/Root/src/transient` WITH (security_invoker=TRUE) AS SELECT 1u AS key;");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/late` TO `marker@as`;");
        env.ExecuteSchemeQuery("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');");

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst/late", "marker@as"); }, "post-snapshot grant");
        WaitUntil([&] { return env.CountRows("/Root/dst/late") == 1u; }, "initial data");
        const auto rows = env.ExecuteDataQuery("SELECT value FROM `/Root/dst/late` WHERE key = 10u;");
        NYdb::TResultSetParser parser(rows.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("value").GetOptionalUtf8().value(), "alive");
        const auto replacement = env.DescribeSelf("/Root/dst/transient");
        UNIT_ASSERT_VALUES_EQUAL(replacement.GetPathType(), NKikimrSchemeOp::EPathTypeView);
    }

    Y_UNIT_TEST(BlockedCatalogObjectNeverGetsSourceAcl) {
        // given
        TSchemeObjectEventsEnv env(MakeCatalogFlags());
        env.WaitForCatalog();
        env.ExecuteSchemeQuery("CREATE TABLE `/Root/dst/occupied` (key Uint32, PRIMARY KEY (key));");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/dst/occupied` TO `local@as`;");
        env.ExecuteSchemeQuery("CREATE TABLE `/Root/src/occupied` (key Uint32, PRIMARY KEY (key));");
        WaitUntil([&] {
            const auto report = env.DescribeReplication();
            return AnyOf(report.GetSchemaSync().GetObjects(), [](const auto& item) {
                return item.GetSrcPath() == "/Root/src/occupied" && !item.HasTargetId()
                    && item.GetState() == NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED;
            });
        }, "blocked object with no target");

        // when
        const auto before = env.DescribeReplication().GetSchemaSync().GetLastWalkTime().SerializeAsString();
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/occupied` TO `source@as`;");
        WaitUntil([&] {
            return before != env.DescribeReplication().GetSchemaSync().GetLastWalkTime().SerializeAsString();
        }, "blocked event rechecked");

        // then
        UNIT_ASSERT(env.HasAce("/Root/dst/occupied", "local@as"));
        UNIT_ASSERT(!env.HasAce("/Root/dst/occupied", "source@as"));
        env.ExecuteSchemeQuery("DROP TABLE `/Root/dst/occupied`;");
        env.RebootController();
        WaitUntil([&] { return env.HasAce("/Root/dst/occupied", "source@as"); }, "grant after owned join");
    }

    Y_UNIT_TEST(CatalogReplayFencesOldGenerationAndDuplicateSeqNoAfterReboot) {
        // given
        TSchemeObjectEventsEnv env(MakeCatalogFlags());
        env.WaitForCatalog();
        const auto src = env.DescribeSelf("/Root/src/table");
        const auto grant = [&](ui64 seqNo, ui64 createTxId, const TString& sid) {
            auto event = MakeGrantsAltered(seqNo, "/Root/src/table", sid);
            auto& path = *event.MutableEntity()->MutablePath();
            path.SetPathType(NKikimrSchemeOp::EPathTypeTable);
            path.SetCreateTxId(createTxId);
            path.MutablePathId()->SetLocalId(src.GetPathId());
            env.WriteEvent(event);
        };
        grant(1, src.GetCreateTxId(), "initial@as");
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "initial@as"); }, "first catalog grant");

        // when
        env.RebootController();
        grant(1, src.GetCreateTxId(), "duplicate@as");
        grant(2, src.GetCreateTxId() + 1, "stale@as");
        env.WriteEvent(MakeGrantsAltered(3, "/Root/src", "marker@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "marker@as"); }, "events after reboot");
        UNIT_ASSERT(env.HasAce("/Root/dst/table", "initial@as"));
        UNIT_ASSERT(!env.HasAce("/Root/dst/table", "duplicate@as"));
        UNIT_ASSERT(!env.HasAce("/Root/dst/table", "stale@as"));
    }

    Y_UNIT_TEST(TopicChangesKeepLocalMirrorWithoutNativeSchemaReplication) {
        // given
        auto flags = MakeCatalogFlags();
        flags.FeatureFlags.SetEnableTopicReplication(true);
        flags.FeatureFlags.SetEnableTopicSchemaReplication(false);
        flags.FeatureFlags.SetEnableTopicDiskSubDomainQuota(true);
        TSchemeObjectEventsEnv env(flags);
        env.WaitForCatalog();
        env.ExecuteSchemeQuery("CREATE TOPIC `/Root/src/topic`;");
        WaitUntil([&] {
            return env.TopicConfig("/Root/dst/topic").GetPartitionConfig().HasMirrorFrom();
        }, "topic mirror");
        const auto before = env.TopicConfig("/Root/dst/topic");

        // when
        env.ExecuteSchemeQuery("ALTER TOPIC `/Root/src/topic` SET (retention_period = Interval('PT2H'));");
        env.ExecuteSchemeQuery("ALTER TOPIC `/Root/src/topic` ADD CONSUMER reader;");
        env.ExecuteSchemeQuery("ALTER TOPIC `/Root/src/topic` ALTER CONSUMER reader SET (important=true);");

        // then
        WaitUntil([&] {
            const auto config = env.TopicConfig("/Root/dst/topic");
            return config.GetPartitionConfig().GetLifetimeSeconds() == 7200 && AnyOf(config.GetConsumers(),
                [](const auto& consumer) { return consumer.GetName() == "reader" && consumer.GetImportant(); });
        }, "consumer and retention changed");
        env.ExecuteSchemeQuery("ALTER TOPIC `/Root/src/topic` DROP CONSUMER reader;");
        WaitUntil([&] { return env.TopicConfig("/Root/dst/topic").ConsumersSize() == 0; }, "consumer removed");
        const auto after = env.TopicConfig("/Root/dst/topic");
        UNIT_ASSERT_VALUES_EQUAL(after.GetReplicationSourceConsumer(), before.GetReplicationSourceConsumer());
        UNIT_ASSERT_VALUES_EQUAL(after.GetPartitionConfig().GetMirrorFrom().GetConsumer(),
            before.GetPartitionConfig().GetMirrorFrom().GetConsumer());
    }

    Y_UNIT_TEST(NoTargetWithoutFlag) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(false));

        // when
        WaitUntil([&] { return env.DescribeReplication().TargetsSize() > 0; }, "table target");

        // then
        const auto result = env.DescribeReplication();
        UNIT_ASSERT_VALUES_EQUAL(result.TargetsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.GetTargets(0).GetSrcPath(), "/Root/src/table");
        UNIT_ASSERT(!env.FindEventsConsumer().has_value());
    }

    Y_UNIT_TEST(GlobalCommitDoesNotWaitForEventsTarget) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), true);
        WaitUntil([&] { return env.FindEventsConsumer().has_value(); }, "events consumer");

        // when
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (1u, "committed"u);)");

        // then
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "globally committed row");
    }

    Y_UNIT_TEST(GrantsAlteredReplacesDestinationAcl) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");

        // when
        env.WriteEvent(MakeGrantsAltered(1, "/Root/src/table", "user1@as"));
        env.WriteEvent(MakeGrantsAltered(1, "/Root/src/table", "user2@as"));
        env.WriteEvent(MakeGrantsAltered(2, "/Root/src", "marker@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "marker@as"); }, "grants on the replication root");
        UNIT_ASSERT(env.HasAce("/Root/dst/table", "user1@as"));
        UNIT_ASSERT(!env.HasAce("/Root/dst/table", "user2@as"));
    }

    Y_UNIT_TEST(MissingGrantDestinationFailsOnlyEventsTarget) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");

        // when
        env.WriteEvent(MakeGrantsAltered(1, "/Root/src/missing", "user1@as"));
        env.WriteEvent(MakeGrantsAltered(2, "/Root/src", "marker@as"));

        // then
        WaitUntil([&] {
            UNIT_ASSERT(!env.HasAce("/Root/dst", "marker@as"));
            const auto report = env.DescribeReplication();
            UNIT_ASSERT(report.GetState().HasStandBy());
            return AnyOf(report.GetTargets(), [](const auto& target) {
                return target.GetSrcPath() == EventsTopicPath && target.IssuesSize() == 1
                    && TStringBuf(target.GetIssues(0).message()).Contains("/Root/dst/missing")
                    && TStringBuf(target.GetIssues(0).message()).Contains("StatusPathDoesNotExist");
            });
        }, "missing path reported on the events target");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (1u, "alive"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "row after event error");
        UNIT_ASSERT(!env.HasAce("/Root/dst", "marker@as"));
    }

    Y_UNIT_TEST(ColumnStoreAndTableFollowSource) {
        // given
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableColumnStore(true);
        TSchemeObjectEventsEnv env(flags);
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");

        // when
        env.ExecuteSchemeQuery(R"(
            CREATE TABLESTORE `/Root/src/store` (ts Timestamp NOT NULL, payload String, PRIMARY KEY(ts))
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        )");
        env.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/src/store/records` (ts Timestamp NOT NULL, payload String, PRIMARY KEY(ts))
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        )");
        env.ExecuteSchemeQuery("ALTER TABLESTORE `/Root/src/store` ADD COLUMN note Uint64;");

        // then
        const TString dst = "/Root/dst/store/records";
        WaitUntil([&] {
            const auto table = env.DescribeColumnTable(dst);
            return table.GetSchema().ColumnsSize() == 3 && AnyOf(table.GetSchema().GetColumns(), [](const auto& column) {
                return column.GetName() == "note" && column.GetType() == "Uint64";
            });
        }, "column store preset change");
        const auto storeId = env.DescribeSelf("/Root/dst/store").GetPathId();
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeColumnTable(dst).GetColumnStorePathId().GetLocalId(), storeId);
        UNIT_ASSERT_UNEQUAL(storeId, env.DescribeSelf("/Root/src/store").GetPathId());
        env.ExecuteSchemeQuery("ALTER TABLESTORE `/Root/src/store` DROP COLUMN note;");
        WaitUntil([&] { return env.DescribeColumnTable(dst).GetSchema().ColumnsSize() == 2; }, "preset column removed");
        env.ExecuteSchemeQuery("DROP TABLE `/Root/src/store/records`;");
        env.ExecuteSchemeQuery("DROP TABLESTORE `/Root/src/store`;");
        WaitUntil([&] { return !env.Exists("/Root/dst/store"); }, "store and its table removed");
        UNIT_ASSERT(env.DescribeReplication().GetState().HasStandBy());
    }

    Y_UNIT_TEST(ColumnTableWithInlineIndexFollowsAlterAndDrop) {
        // given
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        flags.FeatureFlags.SetEnableLocalMinMaxIndex(true);
        TSchemeObjectEventsEnv env(flags);
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        const TString dst = "/Root/dst/records";
        env.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/src/records` (
                ts Timestamp NOT NULL, payload Utf8, PRIMARY KEY(ts),
                INDEX idx_minmax LOCAL USING min_max ON (payload)
            ) PARTITION BY HASH(ts) WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )");
        WaitUntil([&] { return env.DescribeColumnTable(dst).GetSchema().IndexesSize() == 1; }, "inline index");

        // when
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/records` ADD COLUMN note Uint64;");

        // then
        WaitUntil([&] { return env.DescribeColumnTable(dst).GetSchema().ColumnsSize() == 3; }, "indexed table altered");
        env.ExecuteSchemeQuery("DROP TABLE `/Root/src/records`;");
        WaitUntil([&] { return !env.Exists(dst); }, "indexed table dropped");
        UNIT_ASSERT(env.DescribeReplication().GetState().HasStandBy());
    }

    Y_UNIT_TEST(ColumnTableStatisticsFollowSourceWithoutSchemaChanges) {
        // given
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableColumnStatistics(true);
        TSchemeObjectEventsEnv env(flags);
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        const TString dst = "/Root/dst/orders";
        env.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/src/orders` (
                id Uint64 NOT NULL, customer_id Uint64, order_date Date, PRIMARY KEY(id)
            ) WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )");
        WaitUntil([&] { return env.Exists(dst); }, "column table created");

        // when
        env.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/src/orders` ADD STATISTICS cust_date ON (customer_id, order_date) WITH (COUNT_MIN_SKETCH);
        )");

        // then
        WaitUntil([&] {
            const auto table = env.DescribeColumnTable(dst);
            return table.MultiColumnStatisticsSize() == 1 && table.GetMultiColumnStatistics(0).GetName() == "cust_date";
        }, "statistics added");
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/orders` DROP STATISTICS cust_date;");
        WaitUntil([&] {
            const auto table = env.DescribeColumnTable(dst);
            return table.HasSchema() && !table.MultiColumnStatisticsSize();
        }, "statistics dropped");
        UNIT_ASSERT(env.DescribeReplication().GetState().HasStandBy());
    }

    Y_UNIT_TEST(GlobalColumnTableReportsDataLimitationWhileApplyingDdl) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), true);
        WaitUntil([&] { return env.FindEventsConsumer().has_value(); }, "events consumer");

        // when
        env.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/src/metrics` (id Uint64 NOT NULL, PRIMARY KEY(id))
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        )");
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/metrics` (id) VALUES (10ul);");

        // then
        WaitUntil([&] {
            const auto report = env.DescribeReplication();
            return AnyOf(report.GetTargets(), [](const auto& target) {
                return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                    && TStringBuf(target.GetIssues(0).message()).Contains("unavailable in GLOBAL mode");
            });
        }, "GLOBAL limitation reported");
        const TString dst = "/Root/dst/metrics";
        WaitUntil([&] { return env.CountRows(dst) == 0; }, "GLOBAL creates only the column schema");
        env.ExecuteSchemeQuery("DROP TABLE `/Root/src/metrics`;");
        WaitUntil([&] { return !env.Exists(dst) && env.EventsHealthy(); }, "column table drop in GLOBAL");
    }

    Y_UNIT_TEST(ColumnSnapshotFollowsRowsAndDeletesAfterReboot) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        env.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/src/metrics` (
                id Uint64 NOT NULL, bucket Uint32 NOT NULL, payload Utf8, PRIMARY KEY(id, bucket)
            ) WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        )");
        env.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/src/metrics` (id, bucket, payload)
            VALUES (1ul, 1u, "old"u), (1ul, 2u, "remove"u);
        )");
        const TString dst = "/Root/dst/metrics";
        WaitUntil([&] { return env.CountRows(dst) == 2; }, "first complete column snapshot");

        // when
        env.RebootController();
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/metrics` ADD COLUMN marker Uint64;");
        env.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/src/metrics` (id, bucket, payload, marker)
            VALUES (1ul, 1u, "new"u, 42ul), (2ul, 1u, NULL, 77ul);
        )");
        env.ExecuteDataQuery("DELETE FROM `/Root/src/metrics` WHERE bucket = 2u;");

        // then
        WaitUntil([&] { return env.DescribeColumnTable(dst).GetSchema().ColumnsSize() == 4; }, "altered column schema");
        WaitUntil([&] {
            auto result = env.ExecuteDataQuery("SELECT id, bucket, payload, marker FROM `/Root/dst/metrics` ORDER BY id, bucket;");
            NYdb::TResultSetParser rows(result.GetResultSet(0));
            return rows.TryNextRow() && rows.ColumnParser("id").GetUint64() == 1
                && rows.ColumnParser("bucket").GetUint32() == 1 && rows.ColumnParser("payload").GetOptionalUtf8() == "new"
                && rows.ColumnParser("marker").GetOptionalUint64() == 42
                && rows.TryNextRow() && rows.ColumnParser("id").GetUint64() == 2 && rows.ColumnParser("bucket").GetUint32() == 1
                && !rows.ColumnParser("payload").GetOptionalUtf8() && rows.ColumnParser("marker").GetOptionalUint64() == 77
                && !rows.TryNextRow();
        }, "changed and deleted rows after restart");
        env.ExecuteDataQuery("DELETE FROM `/Root/src/metrics` WHERE id > 0ul;");
        WaitUntil([&] { return env.CountRows(dst) == 0; }, "empty snapshot deletes previously copied rows");
        WaitUntil([&] { return env.EventsHealthy(); }, "column snapshot caught up");
        env.ExecuteSchemeQuery("DROP TABLE `/Root/src/metrics`;");
        WaitUntil([&] { return !env.Exists(dst); }, "drop cancels the column worker");
        UNIT_ASSERT(env.DescribeReplication().GetState().HasStandBy());
    }

    Y_UNIT_TEST(ColumnSnapshotReadsMultipleWindows) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        env.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/src/bulk` (id Uint64 NOT NULL, payload String NOT NULL, PRIMARY KEY(id))
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        )");
        const TString payload(600, 'x');

        // when
        env.ExecuteDataQuery(Sprintf(R"(
            REPLACE INTO `/Root/src/bulk`
            SELECT id, "%s" AS payload FROM AS_TABLE(ListMap(ListFromRange(0ul, 17000ul), ($k) -> (AsStruct($k AS id))));
        )", payload.c_str()));

        // then
        const TString dst = "/Root/dst/bulk";
        WaitUntil([&] { return env.CountRows(dst) == 17000; }, "more than 10000 rows and 8 MiB");
        const auto result = env.ExecuteDataQuery("SELECT payload FROM `/Root/dst/bulk` WHERE id = 16999ul;");
        NYdb::TResultSetParser rows(result.GetResultSet(0));
        UNIT_ASSERT(rows.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("payload").GetString(), payload);
        env.ExecuteDataQuery("DELETE FROM `/Root/src/bulk` WHERE id >= 10ul;");
        WaitUntil([&] { return env.CountRows(dst) == 10; }, "delete across multiple key ranges");
        WaitUntil([&] { return env.EventsHealthy(); }, "bulk snapshot completed");
    }

    Y_UNIT_TEST_TWIN(ColumnSnapshotCannotDeleteAfterDone, Reboot) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto dst = env.CreateReadingsTable();

        TBlockEvents<NKqp::TEvKqp::TEvQueryRequest> writes(runtime, [](const auto& ev) {
            const auto& request = ev->Get()->Record.GetRequest();
            return request.HasExpectedTable() && request.GetType() == NKikimrKqp::QUERY_TYPE_SQL_DML
                && TStringBuf(request.GetQuery()).Contains("DELETE FROM");
        });
        env.ExecuteDataQuery("DELETE FROM `/Root/src/readings` WHERE id = 10ul;");
        runtime.WaitFor("column snapshot delete", [&] { return !writes.empty(); }, TDuration::Seconds(60));
        const auto sessionId = writes.front()->Get()->GetSessionId();
        UNIT_ASSERT(sessionId);
        TBlockEvents<NKqp::TEvKqp::TEvCloseSessionRequest> closes(runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetRequest().GetSessionId() == sessionId;
        });
        THashSet<TActorId> closers;
        auto observer = runtime.AddObserver<NKqp::TEvKqp::TEvPingSessionRequest>(
            [&](NKqp::TEvKqp::TEvPingSessionRequest::TPtr& ev) {
                if (ev->Get()->Record.GetRequest().GetSessionId() == sessionId) {
                    closers.insert(ev->Sender);
                }
            });

        // when
        env.ExecuteSchemeQuery(R"(
            ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');
        )");
        runtime.WaitFor("column session drain", [&] { return !closers.empty() && !closes.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(!env.DescribeReplication().GetState().HasDone());
        if (Reboot) {
            env.RebootController();
            runtime.WaitFor("restored column session drain", [&] { return closers.size() > 1; }, TDuration::Seconds(30));
            UNIT_ASSERT(!env.DescribeReplication().GetState().HasDone());
        }
        closes.Stop().Unblock();
        WaitUntil([&] { return env.DescribeReplication().GetState().HasDone(); }, "replication done");

        // then
        UNIT_ASSERT(env.CountRows(dst) == 1);
        env.ExecuteDataQuery("UPSERT INTO `/Root/dst/readings` (id) VALUES (10ul), (20ul);");
        writes.Stop();
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(edge.NodeId()), edge, writes.front()->Release().Release()));
        const auto result = runtime.GrabEdgeEvent<NKqp::TEvKqp::TEvQueryResponse>(edge);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetYdbStatus(), Ydb::StatusIds::BAD_SESSION);
        UNIT_ASSERT(env.CountRows(dst) == 2);
    }

    Y_UNIT_TEST(ColumnSnapshotChecksFeatureFlagOnRecovery) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, NTestHelpers::ERuntimeMode::Simulated);
        auto& flags = env.GetRuntime().GetAppData().FeatureFlags;
        const auto dst = env.CreateReadingsTable();

        // when
        flags.SetEnableSchemeObjectEvents(false);
        env.RebootController();
        env.ExecuteDataQuery("DELETE FROM `/Root/src/readings` WHERE id = 10ul;");
        WaitUntil([&] {
            const auto report = env.DescribeReplication();
            return AnyOf(report.GetTargets(), [](const auto& target) {
                return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                    && TStringBuf(target.GetIssues(0).message()).Contains("disabled by EnableSchemeObjectEvents");
            });
        }, "column snapshots disabled");

        // then
        env.GetRuntime().SimulateSleep(TDuration::Seconds(3));
        UNIT_ASSERT(env.CountRows(dst) == 1);
        flags.SetEnableSchemeObjectEvents(true);
        env.RebootController();
        WaitUntil([&] { return env.CountRows(dst) == 0 && env.EventsHealthy(); }, "column snapshots resumed");
    }

    Y_UNIT_TEST(TruncatedColumnSnapshotCannotDeleteRows) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, NTestHelpers::ERuntimeMode::Simulated);
        const auto dst = env.CreateReadingsTable();

        // when
        {
            bool truncated = false;
            auto observer = env.TruncateColumnSnapshots(truncated);
            env.ExecuteDataQuery("DELETE FROM `/Root/src/readings` WHERE id = 10ul;");
            WaitUntil([&] {
                const auto report = env.DescribeReplication();
                return AnyOf(report.GetTargets(), [](const auto& target) {
                    return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                        && TStringBuf(target.GetIssues(0).message()).Contains("snapshot is truncated");
                });
            }, "truncated snapshot rejected");
            UNIT_ASSERT(truncated);
            UNIT_ASSERT(env.CountRows(dst) == 1);
            env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/readings` ADD COLUMN note Uint64;");
            WaitUntil([&] { return env.DescribeColumnTable(dst).GetSchema().ColumnsSize() == 2; }, "DDL despite data issue");
            UNIT_ASSERT(env.CountRows(dst) == 1);
        }

        // then
        WaitUntil([&] { return env.CountRows(dst) == 0 && env.EventsHealthy(); }, "recovered snapshot and cleared issue");
    }

    Y_UNIT_TEST(ColumnSnapshotSurvivesSourceRecreation) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, NTestHelpers::ERuntimeMode::Simulated);
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        const TString create = "CREATE TABLE `/Root/src/reused` (id Uint64 NOT NULL, PRIMARY KEY(id)) "
            "WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);";
        const TString dst = "/Root/dst/reused";
        env.ExecuteSchemeQuery(create);
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/reused` (id) VALUES (10ul);");
        WaitUntil([&] { return env.CountRows(dst) == 1; }, "first generation");
        const auto oldId = env.DescribeSelf(dst).GetPathId();

        // when
        {
            bool truncated = false;
            auto observer = env.TruncateColumnSnapshots(truncated);
            WaitUntil([&] { return !env.EventsHealthy() && truncated; }, "old worker has a recoverable data error");
            env.ExecuteSchemeQuery("DROP TABLE `/Root/src/reused`;");
            env.ExecuteSchemeQuery(create);
            env.ExecuteDataQuery("UPSERT INTO `/Root/src/reused` (id) VALUES (20ul), (21ul);");
            WaitUntil([&] { return env.Exists(dst) && env.DescribeSelf(dst).GetPathId() != oldId; }, "new destination generation");
        }

        // then
        WaitUntil([&] { return env.CountRows(dst) == 2 && env.EventsHealthy(); }, "new worker has copied the new generation");
        auto result = env.ExecuteDataQuery("SELECT id FROM `/Root/dst/reused` ORDER BY id;");
        NYdb::TResultSetParser rows(result.GetResultSet(0));
        UNIT_ASSERT(rows.TryNextRow() && rows.ColumnParser("id").GetUint64() == 20);
        UNIT_ASSERT(rows.TryNextRow() && rows.ColumnParser("id").GetUint64() == 21);
        UNIT_ASSERT(!rows.TryNextRow());
    }

    Y_UNIT_TEST(CheckedWriteCannotReachAnotherGeneration) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        const TString sql = "CREATE TABLE `/Root/dst/local` (id Uint64 NOT NULL, PRIMARY KEY(id)) "
            "WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);";
        const TString dml = "REPLACE INTO `/Root/dst/local` (id) VALUES (10ul);";
        env.ExecuteSchemeQuery(sql);
        const auto original = env.DescribeSelf("/Root/dst/local");
        const ui64 version = env.DescribeColumnTable("/Root/dst/local").GetSchema().GetVersion();
        UNIT_ASSERT(version);
        UNIT_ASSERT_VALUES_EQUAL(env.WriteWithExpectedTable(dml, original, version), Ydb::StatusIds::SUCCESS);
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/dst/local` ADD COLUMN extra Uint64;");
        UNIT_ASSERT_VALUES_EQUAL(env.WriteWithExpectedTable(dml, original, version), Ydb::StatusIds::PRECONDITION_FAILED);

        // when
        env.ExecuteSchemeQuery("DROP TABLE `/Root/dst/local`;");
        env.ExecuteSchemeQuery(sql);
        const auto replacement = env.DescribeSelf("/Root/dst/local");

        // then
        UNIT_ASSERT_UNEQUAL(original.GetPathId(), replacement.GetPathId());
        UNIT_ASSERT_VALUES_EQUAL(env.WriteWithExpectedTable(dml, original), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT(env.CountRows("/Root/dst/local") == 0);
        UNIT_ASSERT_VALUES_EQUAL(env.WriteWithExpectedTable(dml, replacement), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(env.CountRows("/Root/dst/local") == 1);
    }
    Y_UNIT_TEST(StandaloneColumnTableRejectsLocalReplacement) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        const TString dst = "/Root/dst/records";
        env.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/src/records` (ts Timestamp NOT NULL, payload String, PRIMARY KEY(ts))
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        )");
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/records` ADD COLUMN note Uint64;");
        WaitUntil([&] { return env.DescribeColumnTable(dst).GetSchema().ColumnsSize() == 3; }, "standalone column added");
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/records` DROP COLUMN note;");
        WaitUntil([&] { return env.DescribeColumnTable(dst).GetSchema().ColumnsSize() == 2; }, "standalone column removed");

        // when
        env.ExecuteSchemeQuery("DROP TABLE `/Root/dst/records`;");
        env.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/dst/records` (ts Timestamp NOT NULL, PRIMARY KEY(ts))
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        )");
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/records` ADD COLUMN other Uint64;");

        // then
        WaitUntil([&] {
            const auto report = env.DescribeReplication();
            return AnyOf(report.GetTargets(), [](const auto& target) {
                return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                    && TStringBuf(target.GetIssues(0).message()).Contains("unowned destination path");
            });
        }, "local replacement protected");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeColumnTable(dst).GetSchema().ColumnsSize(), 1);
    }

    Y_UNIT_TEST(UnmatchedDropCannotRemoveLocalDirectory) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        env.ExecuteSchemeQuery(R"(CREATE TABLE `/Root/dst/dir/child` (id Uint64, PRIMARY KEY(id));)");
        env.ExecuteSchemeQuery(R"(DROP TABLE `/Root/dst/dir/child`;)");
        UNIT_ASSERT(env.Exists("/Root/dst/dir"));

        // when
        auto event = MakeEvent(1, "/Root/src/dir");
        event.MutableDirectoryDropped();
        env.WriteEvent(event);

        // then
        WaitUntil([&] {
            const auto report = env.DescribeReplication();
            return AnyOf(report.GetTargets(), [](const auto& target) {
                return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                    && TStringBuf(target.GetIssues(0).message()).Contains("unowned destination path");
            });
        }, "unowned directory rejected");
        UNIT_ASSERT(env.Exists("/Root/dst/dir"));
    }

    Y_UNIT_TEST(DirectoryOwnerAndAttributesFollowSource) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");

        // when
        env.WriteEvent([] {
            auto event = MakeEvent(1, "/Root/src/dir");
            event.MutableDirectoryCreated();
            return event;
        }());
        env.WriteEvent([] {
            auto event = MakeEvent(2, "/Root/src/dir");
            auto& attr = *event.MutableUserAttributesAltered()->AddAttributes();
            attr.SetKey("team");
            attr.SetValue("replication");
            return event;
        }());
        env.WriteEvent([] {
            auto event = MakeEvent(3, "/Root/src/table");
            event.MutableOwnerAltered()->SetOwner("owner1@as");
            return event;
        }());

        // then
        WaitUntil([&] { return env.Exists("/Root/dst/dir"); }, "created directory");
        WaitUntil([&] { return env.FindUserAttribute("/Root/dst/dir", "team") == "replication"; }, "user attribute");
        WaitUntil([&] { return env.DescribeSelf("/Root/dst/table").GetOwner() == "owner1@as"; }, "new owner");

        // when
        env.WriteEvent([] {
            auto event = MakeEvent(4, "/Root/src/dir");
            event.MutableDirectoryDropped();
            return event;
        }());

        // then
        WaitUntil([&] { return !env.Exists("/Root/dst/dir"); }, "dropped directory");
    }
}

}
