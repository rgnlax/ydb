#include "public_events.h"
#include "scheme_object_event_dispatcher.h"
#include "target_table.h"

#include <ydb/core/scheme_object_events/protos/events.pb.h>
#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_table.h>
#include <ydb/core/tx/replication/ut_helpers/test_topic.h>
#include <ydb/core/tx/replication/ut_helpers/write_topic.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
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
            const TString& nestedJob = {})
        : Env(flags)
        , TableClient(Env.GetDriver())
        , TopicClient(Env.GetDriver())
    {
        auto& runtime = Env.GetRuntime();
        if (nestedJob) {
            auto& defaults = runtime.GetAppData().ReplicationConfig;
            defaults.SetInitialScan(false);
            auto& mapping = *defaults.AddNestedJobMappings();
            mapping.SetKind(NKikimrReplication::TReplicationDefaults::TNestedJobMapping::ASYNC_REPLICATION);
            mapping.SetSourceEndpoint(Env.GetEndpoint());
            mapping.SetSourcePath("/Root/src/" + nestedJob);
            mapping.SetDestinationPath("/Root/dst/" + nestedJob);
        }
        const auto service = runtime.Register(CreateReplicationService());
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), service);

        Env.MkDir("/Root", ".metadata");
        UNIT_ASSERT_VALUES_EQUAL(Env.CreateTopic("/Root/.metadata", *NTestHelpers::MakeTopicDescription(
            NTestHelpers::TTestTopicDescription{.Name = "scheme_object_events"})), NMsgBusProxy::MSTATUS_OK);
        Env.MkDir("/Root", "src");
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

        ExecuteSchemeQuery(Sprintf(R"(
            CREATE ASYNC REPLICATION `/Root/replication` FOR `/Root/src` AS `/Root/dst`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin"%s%s);
        )", Env.GetEndpoint().c_str(),
            nestedJob ? ", INITIAL_SCAN = TRUE" : "",
            globalConsistency ? R"(, CONSISTENCY_LEVEL = "GLOBAL", COMMIT_INTERVAL = Interval("PT1S"))" : ""));
    }

    NYdb::TStatus RunSchemeQuery(const TString& query) {
        return Env.RunCall([&] {
            auto session = TableClient.CreateSession().ExtractValueSync();
            UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
            return session.GetSession().ExecuteSchemeQuery(query).ExtractValueSync();
        });
    }

    void ExecuteSchemeQuery(const TString& query) {
        const auto result = RunSchemeQuery(query);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    NYdb::NTable::TDataQueryResult ExecuteDataQuery(const TString& query) {
        auto session = TableClient.CreateSession().ExtractValueSync();
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
        auto result = session.GetSession().ExecuteDataQuery(query,
            NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result;
    }

    std::optional<ui64> CountRows(const TString& table) {
        auto session = TableClient.CreateSession().ExtractValueSync();
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
        const auto result = session.GetSession().ExecuteDataQuery(
            Sprintf("SELECT COUNT(*) AS cnt FROM `%s`;", table.c_str()),
            NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        if (!result.IsSuccess()) {
            return std::nullopt;
        }
        NYdb::TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        return parser.ColumnParser("cnt").GetUint64();
    }

    std::optional<NYdb::NTopic::TConsumer> FindEventsConsumer() {
        const auto result = TopicClient.DescribeTopic(EventsTopicPath).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& consumers = result.GetTopicDescription().GetConsumers();
        if (consumers.empty()) {
            return std::nullopt;
        }
        return consumers.front();
    }

    const TString& Endpoint() const {
        return Env.GetEndpoint();
    }

    NKikimrReplication::TReplicationConfig ReplicationConfig(const TString& path) {
        return Env.GetDescription(path).GetPathDescription().GetReplicationDescription().GetConfig();
    }

    NKikimrReplication::TEvDescribeReplicationResult DescribeReplication(const TString& path = "/Root/replication") {
        const auto controllerId = Env.GetDescription(path)
            .GetPathDescription().GetReplicationDescription().GetControllerId();
        auto request = MakeHolder<TEvController::TEvDescribeReplication>();
        Env.GetPathId(path).ToProto(request->Record.MutablePathId());
        const auto result = Env.Send<TEvController::TEvDescribeReplicationResult>(controllerId, std::move(request));
        return result->Get()->Record;
    }

    bool Exists(const TString& path) {
        return Env.GetDescription(path).GetSchemeStatus() == NKikimrScheme::StatusSuccess;
    }

    NKikimrSchemeOp::TDirEntry DescribeSelf(const TString& path) {
        return Env.GetDescription(path).GetPathDescription().GetSelf();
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

    Y_UNIT_TEST(LegacyNestedJobsAreSkippedWithoutAnExplicitMapping) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        auto replication = MakeEvent(1, "/Root/src/job");
        replication.MutableAsyncReplicationCreated()->SetDestination("copy");
        auto transfer = MakeEvent(2, "/Root/src/transfer");
        transfer.MutableTransferCreated()->SetDestination("table");

        // when
        env.WriteEvent(replication);
        env.WriteEvent(transfer);
        env.WriteEvent(replication);
        env.WriteEvent(MakeGrantsAltered(3, "/Root/src", "marker@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "marker@as"); }, "event after nested jobs");
        UNIT_ASSERT(!env.Exists("/Root/dst/job"));
        UNIT_ASSERT(!env.Exists("/Root/dst/copy"));
        UNIT_ASSERT(!env.Exists("/Root/dst/transfer"));
        UNIT_ASSERT(env.DescribeReplication().GetState().HasStandBy());
    }

    Y_UNIT_TEST_TWIN(MappedNestedReplicationScansOnlyOneTable, Directory) {
        // given
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaSync(true);
        flags.FeatureFlags.SetEnableChangefeedsOnIndexTables(true);
        TSchemeObjectEventsEnv env(flags, true, "job");
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer().has_value(); }, "outer replication");
        env.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/input` (
                key Uint32, value Uint32, PRIMARY KEY (key), INDEX by_value GLOBAL ON (value)
            );
        )");
        env.ExecuteDataQuery("UPSERT INTO `/Root/input` (key, value) VALUES (10u, 1u);");

        auto event = MakeEvent(1, "/Root/src/job");
        event.MutableEntity()->MutablePath()->MutablePathId()->SetLocalId(91);
        auto& job = *event.MutableAsyncReplicationCreated();
        job.SetEndpoint(env.Endpoint());
        job.SetDatabase("/Root");
        job.SetSource(Directory ? "/Root/src" : "/Root/input");
        job.SetDestination("copy");

        // when
        env.WriteEvent(event);
        env.WriteEvent(event);
        env.WriteEvent(MakeGrantsAltered(2, "/Root/src", "after_job@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "after_job@as"); }, "event after nested CREATE replay");
        UNIT_ASSERT(env.Exists("/Root/dst/job"));
        const auto config = env.ReplicationConfig("/Root/dst/job");
        UNIT_ASSERT(config.GetNestedTableOnly());
        UNIT_ASSERT(config.HasInitialScan() && config.GetInitialScan());
        UNIT_ASSERT(!config.GetSchemaSync().GetEnabled());
        if (Directory) {
            WaitUntil([&] {
                const auto report = env.DescribeReplication("/Root/dst/job");
                const auto& error = report.GetState().GetError();
                return error.IssuesSize() && TStringBuf(error.GetIssues(0).message()).Contains("requires a row table");
            }, "directory rejected during nested discovery");
            UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplication("/Root/dst/job").TargetsSize(), 0);
            UNIT_ASSERT(!env.Exists("/Root/dst/copy"));
        } else {
            WaitUntil([&] { return env.CountRows("/Root/dst/copy") == 1u; }, "nested initial scan");
            const auto report = env.DescribeReplication("/Root/dst/job");
            UNIT_ASSERT(report.GetState().HasStandBy());
            size_t tables = 0;
            size_t indexes = 0;
            for (const auto& target : report.GetTargets()) {
                UNIT_ASSERT(target.GetSrcPath() != EventsTopicPath);
                if (target.GetSrcPath() == "/Root/input/by_value") {
                    UNIT_ASSERT_VALUES_EQUAL(target.GetDstPath(), "/Root/dst/copy/by_value/indexImplTable");
                    ++indexes;
                    continue;
                }
                UNIT_ASSERT_VALUES_EQUAL(target.GetSrcPath(), "/Root/input");
                UNIT_ASSERT_VALUES_EQUAL(target.GetDstPath(), "/Root/dst/copy");
                ++tables;
            }
            UNIT_ASSERT_VALUES_EQUAL(tables, 1);
            UNIT_ASSERT_VALUES_EQUAL(indexes, 1);
            env.ExecuteDataQuery("UPSERT INTO `/Root/input` (key, value) VALUES (20u, 2u);");
            WaitUntil([&] { return env.CountRows("/Root/dst/copy") == 2u; }, "nested live change");

            env.ExecuteSchemeQuery("ALTER ASYNC REPLICATION `/Root/dst/job` SET (STATE = 'PAUSED');");
            const auto checkSourcePinned = [&](const TString& endpoint, const TString& database) {
                const auto result = env.RunSchemeQuery(Sprintf(R"(
                    ALTER ASYNC REPLICATION `/Root/dst/job`
                    SET (CONNECTION_STRING = "grpc://%s/?database=%s");
                )", endpoint.c_str(), database.c_str()));
                UNIT_ASSERT(!result.IsSuccess());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "source endpoint or database of a nested replication");
            };
            checkSourcePinned("localhost:1", "/Root");
            checkSourcePinned(env.Endpoint(), "/Other");
        }
    }

    Y_UNIT_TEST(NestedTableIgnoresEventsFromReplacementAtSamePath) {
        // given
        NKikimrReplication::TReplicationConfig config;
        config.SetNestedTableOnly(true);
        auto& root = *config.MutableSpecific()->AddTargets();
        root.SetSrcPath("/Root/input");
        root.SetDstPath("/Root/dst/copy");
        TReplication replication(1, TPathId(1, 1), config, "/Root");
        replication.AddTarget(TReplication::ETargetKind::Table,
            std::make_shared<TTargetTable::TTableConfig>(root.GetSrcPath(), root.GetDstPath()));
        TSchemeObjectEventDispatcher dispatcher;
        const auto checkSkipped = [&](NKikimrSchemeObjectEvents::TEvent event) {
            UNIT_ASSERT(dispatcher.Decide(replication, 2, event).Action == TSchemeObjectEventDispatcher::EAction::Skip);
        };

        // when / then
        checkSkipped(MakeGrantsAltered(1, "/Root/input", "replacement@as"));
        checkSkipped(MakeGrantsAltered(2, "/Root/input/child", "replacement@as"));
        auto event = MakeEvent(3, "/Root/input");
        event.MutableOwnerAltered();
        checkSkipped(event);
        event.MutableDirectoryCreated();
        checkSkipped(event);
        event.MutableTopicCreated();
        checkSkipped(event);
    }

    Y_UNIT_TEST(MappedNestedDropIgnoresLocalJob) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, "job");
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer().has_value(); }, "outer replication");
        env.ExecuteSchemeQuery(Sprintf(R"(
            CREATE ASYNC REPLICATION `/Root/dst/job` FOR `/Root/src/table` AS `/Root/dst/local`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin");
        )", env.Endpoint().c_str()));
        const auto id = env.DescribeSelf("/Root/dst/job").GetPathId();
        auto drop = MakeEvent(1, "/Root/src/job");
        drop.MutableEntity()->MutablePath()->MutablePathId()->SetLocalId(91);
        drop.MutableAsyncReplicationDropped();

        // when
        env.WriteEvent(drop);
        env.WriteEvent(MakeGrantsAltered(2, "/Root/src", "after_drop@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "after_drop@as"); }, "event after stale nested DROP");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf("/Root/dst/job").GetPathId(), id);
        const auto config = env.ReplicationConfig("/Root/dst/job");
        UNIT_ASSERT(!config.GetNestedTableOnly());
        UNIT_ASSERT(!config.GetInitialScan());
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
