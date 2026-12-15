#include "public_events.h"
#include "scheme_object_event_handlers.h"

#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/scheme_object_events/protos/events.pb.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_table.h>
#include <ydb/core/tx/replication/ut_helpers/test_topic.h>
#include <ydb/core/tx/replication/ut_helpers/write_topic.h>
#include <ydb/core/tx/sequenceshard/public/events.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/digest/city.h>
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
    entity.MutablePathId()->SetLocalId(path == "/Root/src" ? 1 : path == "/Root/src/dir" ? 11 : 10);
    return event;
}

NTestHelpers::TFeatureFlags MakeCatalogFlags() {
    auto flags = MakeFeatureFlags(true);
    flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
    flags.FeatureFlags.SetEnableAsyncReplicationSchemaSync(true);
    return flags;
}

NKikimrSchemeObjectEvents::TEvent MakeSequenceEvent(ui64 seqNo, bool create) {
    auto event = MakeEvent(seqNo, "/Root/src/seq");
    const auto setOptions = [](auto& change) {
        change.SetMinValue(1);
        change.SetMaxValue(10000);
        change.SetStartValue(1);
        change.SetIncrement(1);
        change.SetCache(10);
        change.SetDataType("Int64");
    };
    if (create) {
        setOptions(*event.MutableSequenceCreated());
    } else {
        setOptions(*event.MutableSequenceAltered());
        event.MutableSequenceAltered()->SetNextValue(101);
    }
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
        NTestHelpers::ERuntimeMode mode = NTestHelpers::ERuntimeMode::RealThreads, const TString& tableName = "table")
        : Env(flags, true, mode)
        , TableClient(Env.GetDriver())
        , TopicClient(Env.GetDriver())
    {
        auto& runtime = Env.GetRuntime();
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
                .Name = tableName,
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
        Env.RunCall([&] {
            auto session = TableClient.CreateSession().ExtractValueSync();
            UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
            const auto result = session.GetSession().ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        });
    }

    auto& GetRuntime() {
        return Env.GetRuntime();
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
        UNIT_ASSERT(Env.RunCall([&] {
            return NTestHelpers::WriteTopic(Env, EventsTopicPath, std::string_view(data.data(), data.size()),
                NYdb::NTopic::ECodec::RAW);
        }));
    }

    bool EventsIssue(TStringBuf message) {
        const auto report = DescribeReplication();
        return AnyOf(report.GetTargets(), [&](const auto& target) {
            return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                && TStringBuf(target.GetIssues(0).message()).Contains(message);
        });
    }

    enum class EOrigin { Replication, Local, Forged, Lookup };

    NKikimrScheme::TEvModifySchemeTransactionResult ProposeWithoutController(
        const NKikimrSchemeObjectEvents::TEvent& event, const TString& dstPath, EOrigin origin = EOrigin::Replication)
    {
        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        const auto owner = Env.GetPathId("/Root/replication");
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(++NextTxId, owner.OwnerId);
        const auto* handler = FindSchemeObjectEventHandler(event.GetChangeCase());
        UNIT_ASSERT(handler);
        auto& tx = *request->Record.AddTransaction();
        tx = std::get<NKikimrSchemeOp::TModifyScheme>(handler->BuildOperation(event, dstPath, {}));
        tx.SetFailOnExist(event.HasSequenceCreated() || event.HasDirectoryCreated());
        if (origin != EOrigin::Local) {
            const auto report = DescribeReplication();
            const auto& targets = report.GetTargets();
            const auto target = FindIf(targets, [](const auto& candidate) {
                return candidate.GetSrcPath() == EventsTopicPath;
            });
            UNIT_ASSERT(target != targets.end());
            auto& key = *request->Record.MutableSchemeObjectEvent();
            owner.ToProto(key.MutableReplicationPathId());
            key.SetTargetId(target->GetId());
            key.SetProducerId(event.GetProducerId());
            key.SetSeqNo(event.GetSeqNo());
            key.SetFingerprint(CityHash64WithSeed(event.SerializeAsString(), CityHash64(dstPath)));
            key.SetLookupOnly(origin == EOrigin::Lookup);
            tx.SetInternal(origin != EOrigin::Forged);
        }
        const auto result = Env.Send<TEvSchemeShard::TEvModifySchemeTransactionResult>(owner.OwnerId, std::move(request));
        const auto& record = result->Get()->Record;
        if (record.GetStatus() == NKikimrScheme::StatusAccepted) {
            const auto txId = record.HasOriginalTxId() ? record.GetOriginalTxId() : record.GetTxId();
            Env.Send<TEvSchemeShard::TEvNotifyTxCompletionResult>(owner.OwnerId, new TEvSchemeShard::TEvNotifyTxCompletion(txId));
        }
        return record;
    }

    void RestartSchemeShardAndController() {
        const auto replication = Env.GetDescription("/Root/replication").GetPathDescription();
        auto& runtime = Env.GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        for (const auto tablet : {replication.GetSelf().GetSchemeshardId(), replication.GetReplicationDescription().GetControllerId()}) {
            const auto generation = [&]() -> ui32 {
                runtime.Send(new IEventHandle(MakeStateStorageProxyID(), edge, new TEvStateStorage::TEvLookup(tablet, 0)));
                const auto info = runtime.GrabEdgeEvent<TEvStateStorage::TEvInfo>(edge);
                return info && info->Get()->Status == NKikimrProto::OK ? info->Get()->CurrentGeneration : 0;
            };
            const auto before = generation();
            UNIT_ASSERT_GT(before, 0);
            ForwardToTablet(runtime, tablet, Env.GetSender(), new TEvents::TEvPoisonPill());
            WaitUntil([&] { return generation() > before; }, "tablet reboot");
            InvalidateTabletResolverCache(runtime, tablet);
        }
    }

    ui64 SequenceVersion() {
        return Env.GetDescription("/Root/dst/seq").GetPathDescription().GetSequenceDescription().GetVersion();
    }

private:
    NTestHelpers::TEnv<> Env;
    NYdb::NTable::TTableClient TableClient;
    NYdb::NTopic::TTopicClient TopicClient;
    ui64 NextTxId = 281474976716000;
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
        auto restricted = MakeGrantsAltered(1, "/Root/src/table", "user1@as");
        restricted.MutableGrantsAltered()->MutableAcl()->SetInterruptInheritance(true);
        env.WriteEvent(restricted);
        env.WriteEvent(MakeGrantsAltered(1, "/Root/src/table", "user2@as"));
        env.WriteEvent(MakeGrantsAltered(2, "/Root/src", "marker@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "marker@as"); }, "grants on the replication root");
        UNIT_ASSERT(env.HasAce("/Root/dst/table", "user1@as"));
        UNIT_ASSERT(!env.HasAce("/Root/dst/table", "user2@as"));
        UNIT_ASSERT(NACLib::TACL(env.DescribeSelf("/Root/dst/table").GetACL()).GetInterruptInheritance());

        // when
        auto reset = MakeEvent(3, "/Root/src/table");
        reset.MutableGrantsAltered()->MutableAcl();
        env.WriteEvent(reset);
        env.WriteEvent(MakeGrantsAltered(4, "/Root/src", "reset@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "reset@as"); }, "explicitly empty ACL applied");
        const NACLib::TACL acl(env.DescribeSelf("/Root/dst/table").GetACL());
        UNIT_ASSERT(!acl.GetInterruptInheritance());
        UNIT_ASSERT_VALUES_EQUAL(acl.ACESize(), 0);
    }

    Y_UNIT_TEST_TWIN(RejectedGrantPreservesLocalAcl, ReplaceTable) {
        // given
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(false);
        TSchemeObjectEventsEnv env(flags);
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        env.WriteEvent(MakeGrantsAltered(1, "/Root/src/table", "initial@as"));
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "initial@as"); }, "initial grant");
        auto grant = MakeGrantsAltered(2, "/Root/src/table", "source@as");
        if (ReplaceTable) {
            const auto originalId = env.DescribeSelf("/Root/dst/table").GetPathId();
            env.ExecuteSchemeQuery("DROP TABLE `/Root/dst/table`;");
            env.ExecuteSchemeQuery("CREATE TABLE `/Root/dst/table` (key Uint32, PRIMARY KEY (key));");
            UNIT_ASSERT_UNEQUAL(env.DescribeSelf("/Root/dst/table").GetPathId(), originalId);
        } else {
            grant.MutableGrantsAltered()->ClearAcl();
        }
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/dst/table` TO `local@as`;");
        const auto before = env.DescribeSelf("/Root/dst/table").GetACL();

        // when
        env.WriteEvent(grant);

        // then
        const TStringBuf expected = ReplaceTable ? "unowned catalog path" : "no ACL snapshot";
        WaitUntil([&] {
            const auto report = env.DescribeReplication();
            return AnyOf(report.GetTargets(), [&](const auto& target) {
                return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                    && TStringBuf(target.GetIssues(0).message()).Contains(expected);
            });
        }, "unsafe grant rejected");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf("/Root/dst/table").GetACL(), before);
        UNIT_ASSERT(env.HasAce("/Root/dst/table", "local@as"));
        UNIT_ASSERT(!env.HasAce("/Root/dst/table", "source@as"));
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

    Y_UNIT_TEST(MissingSequenceDropWaitsForOriginalPlan) {
        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer(); }, "event worker");
        env.WriteEvent(MakeSequenceEvent(1, true));
        env.WriteEvent(MakeGrantsAltered(2, "/Root/src", "before_drop@as"));
        WaitUntil([&] { return env.HasAce("/Root/dst", "before_drop@as"); }, "sequence creation");

        ui64 dropTxId = 0;
        bool lost = false;
        bool lookup = false;
        bool waiting = false;
        bool completed = false;
        bool next = false;
        TAutoPtr<IEventHandle> held;
        auto describe = runtime.AddObserver<TEvSchemeShard::TEvDescribeScheme>([&](const auto& ev) {
            if (ev->Get()->Record.GetPath() == "/Root/dst/seq") {
                runtime.EnableScheduleForActor(ev->Sender);
            }
        });
        auto proposals = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            const auto& key = record.GetSchemeObjectEvent();
            if (key.GetProducerId() != ProducerId) {
                return;
            }
            if (key.GetSeqNo() == 3) {
                if (!dropTxId) {
                    UNIT_ASSERT(!key.GetLookupOnly());
                    dropTxId = record.GetTxId();
                } else {
                    UNIT_ASSERT(key.GetLookupOnly());
                    lookup = true;
                }
            } else if (key.GetSeqNo() == 4) {
                UNIT_ASSERT(completed);
                next = true;
            }
        });
        auto replies = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](auto& ev) {
            if (dropTxId && ev->Get()->Record.GetTxId() == dropTxId) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
                lost = true;
                ev.Reset();
            }
        });
        auto parts = runtime.AddObserver<NSequenceShard::TEvSequenceShard::TEvDropSequenceResult>([&](auto& ev) {
            if (dropTxId && ev->Get()->Record.GetTxId() == dropTxId) {
                held.Reset(ev.Release());
            }
        });
        auto subscribed = runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletionRegistered>([&](const auto& ev) {
            if (dropTxId && ev->Get()->Record.GetTxId() == dropTxId) {
                waiting = true;
            }
        });
        auto done = runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletionResult>([&](const auto& ev) {
            if (dropTxId && ev->Get()->Record.GetTxId() == dropTxId) {
                completed = true;
            }
        });

        // when
        auto drop = MakeEvent(3, "/Root/src/seq");
        drop.MutableSequenceDropped();
        env.WriteEvent(drop);
        env.WriteEvent(MakeGrantsAltered(4, "/Root/src", "after_drop@as"));
        runtime.WaitFor("receipt lookup and original notification subscription", [&] {
            return lost && held && lookup && waiting;
        }, TDuration::Seconds(60));

        // then
        UNIT_ASSERT(!completed && !next);
        UNIT_ASSERT(!env.HasAce("/Root/dst", "after_drop@as"));
        parts.Remove();
        runtime.Send(held.Release());
        WaitUntil([&] { return env.HasAce("/Root/dst", "after_drop@as"); }, "event after completed DROP");
        UNIT_ASSERT(completed && next);
    }

    Y_UNIT_TEST(MissingDropLookupCannotDeleteAnObjectThatAppeared) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer(); }, "event worker");
        auto drop = MakeEvent(1, "/Root/src/seq");
        drop.MutableSequenceDropped();
        const TString path = "/Root/dst/seq";
        const auto local = TSchemeObjectEventsEnv::EOrigin::Local;

        // when
        const auto created = env.ProposeWithoutController(MakeSequenceEvent(1, true), path, local);
        UNIT_ASSERT_VALUES_EQUAL(created.GetStatus(), NKikimrScheme::StatusAccepted);
        const auto lookup = env.ProposeWithoutController(drop, path, TSchemeObjectEventsEnv::EOrigin::Lookup);

        // then
        UNIT_ASSERT_VALUES_EQUAL(lookup.GetStatus(), NKikimrScheme::StatusTxIdNotExists);
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf(path).GetPathId(), created.GetPathId());
        UNIT_ASSERT_VALUES_EQUAL(env.ProposeWithoutController(drop, path, local).GetStatus(), NKikimrScheme::StatusAccepted);
        env.WriteEvent(drop);
        env.WriteEvent(MakeGrantsAltered(2, "/Root/src", "after_missing@as"));
        WaitUntil([&] { return env.HasAce("/Root/dst", "after_missing@as"); }, "missing DROP was a no-op");
    }

    Y_UNIT_TEST(RetryRootGrantAfterConcurrentChildCreation) {
        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer(); }, "event worker");
        const auto rootId = env.DescribeSelf("/Root/dst").GetPathId();
        TAutoPtr<IEventHandle> held;
        ui64 firstTxId = 0;
        ui64 firstVersion = 0;
        bool stale = false;
        bool retried = false;
        auto describe = runtime.AddObserver<TEvSchemeShard::TEvDescribeScheme>([&](const auto& ev) {
            if (ev->Get()->Record.GetPath() == "/Root/dst") {
                runtime.EnableScheduleForActor(ev->Sender);
            }
        });
        auto proposals = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetSchemeObjectEvent().GetProducerId() != ProducerId) {
                return;
            }
            const auto& fence = record.GetTransaction(0).GetApplyIf(0);
            UNIT_ASSERT_VALUES_EQUAL(fence.GetPathId(), rootId);
            UNIT_ASSERT(fence.HasPathVersion());
            if (!firstTxId) {
                firstTxId = record.GetTxId();
                firstVersion = fence.GetPathVersion();
                held.Reset(ev.Release());
            } else {
                UNIT_ASSERT(stale);
                UNIT_ASSERT_UNEQUAL(record.GetTxId(), firstTxId);
                UNIT_ASSERT_GT(fence.GetPathVersion(), firstVersion);
                retried = true;
            }
        });
        auto replies = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (firstTxId && record.GetTxId() == firstTxId) {
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrScheme::StatusPreconditionFailed);
                UNIT_ASSERT_STRING_CONTAINS(record.GetReason(), "ApplyIf");
                stale = true;
            }
        });

        // when
        env.WriteEvent(MakeGrantsAltered(1, "/Root/src", "root_grant@as"));
        runtime.WaitFor("first grant proposal", [&] { return !!held; }, TDuration::Seconds(60));
        env.ExecuteSchemeQuery("CREATE TABLE `/Root/dst/new_child` (id Uint64, PRIMARY KEY (id));");
        runtime.Send(held.Release());

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "root_grant@as"); }, "root grant retried");
        UNIT_ASSERT(stale && retried);
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf("/Root/dst").GetPathId(), rootId);
    }

    Y_UNIT_TEST(DelayedMkdirDoesNotAdoptImplicitDirectory) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, NTestHelpers::ERuntimeMode::RealThreads, "dir/table");
        WaitUntil([&] { return env.Exists("/Root/dst/dir/table") && env.FindEventsConsumer(); }, "nested table");
        const auto dir = env.DescribeSelf("/Root/dst/dir");
        UNIT_ASSERT_VALUES_EQUAL(dir.GetCreateTxId(), env.DescribeSelf("/Root/dst/dir/table").GetCreateTxId());

        // when
        auto root = MakeEvent(1, "/Root/src");
        root.MutableDirectoryCreated();
        env.WriteEvent(root);
        auto create = MakeEvent(2, "/Root/src/dir");
        create.MutableDirectoryCreated();
        env.WriteEvent(create);
        env.WriteEvent(MakeGrantsAltered(3, "/Root/src", "after_mkdir@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "after_mkdir@as"); }, "delayed directory events");
        env.RestartSchemeShardAndController();
        env.WriteEvent(MakeGrantsAltered(4, "/Root/src/dir", "observed@as"));
        WaitUntil([&] { return env.HasAce("/Root/dst/dir", "observed@as"); }, "metadata for the observed generation");
        auto drop = MakeEvent(5, "/Root/src/dir");
        drop.MutableDirectoryDropped();
        env.WriteEvent(drop);
        WaitUntil([&] { return env.EventsIssue("unowned destination path"); }, "no ownership from implicit MkDir");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf("/Root/dst/dir").GetPathId(), dir.GetPathId());
    }

    Y_UNIT_TEST(ExistingLocalDirectoryIsNotImplicit) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer(); }, "event worker");
        env.ExecuteSchemeQuery("CREATE TABLE `/Root/dst/dir/child` (id Uint64, PRIMARY KEY (id));");

        // when
        auto create = MakeEvent(1, "/Root/src/dir");
        create.MutableDirectoryCreated();
        env.WriteEvent(create);

        // then
        WaitUntil([&] { return env.EventsIssue("unowned destination directory"); }, "rejected local MkDir");
        UNIT_ASSERT(env.Exists("/Root/dst/dir/child"));
    }

    Y_UNIT_TEST_TWIN(RejectGrantOnUnownedDescendant, ReplacedDirectory) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer(); }, "event worker");
        const TString path = "/Root/dst/dir";
        if (ReplacedDirectory) {
            auto create = MakeEvent(1, "/Root/src/dir");
            create.MutableDirectoryCreated();
            env.WriteEvent(create);
            env.WriteEvent(MakeGrantsAltered(2, "/Root/src", "created@as"));
            WaitUntil([&] { return env.HasAce("/Root/dst", "created@as"); }, "directory ownership");
            const auto originalId = env.DescribeSelf(path).GetPathId();
            env.RestartSchemeShardAndController();
            auto drop = MakeEvent(3, "/Root/src/dir");
            drop.MutableDirectoryDropped();
            const auto local = TSchemeObjectEventsEnv::EOrigin::Local;
            UNIT_ASSERT_VALUES_EQUAL(env.ProposeWithoutController(drop, path, local).GetStatus(), NKikimrScheme::StatusAccepted);
            UNIT_ASSERT_VALUES_EQUAL(env.ProposeWithoutController(create, path, local).GetStatus(), NKikimrScheme::StatusAccepted);
            UNIT_ASSERT_UNEQUAL(env.DescribeSelf(path).GetPathId(), originalId);
        } else {
            env.ExecuteSchemeQuery("CREATE TABLE `/Root/dst/dir` (id Uint64, PRIMARY KEY (id));");
        }
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/dst/dir` TO `local@as`;");
        const auto before = env.DescribeSelf(path).GetACL();

        // when
        env.WriteEvent(MakeGrantsAltered(ReplacedDirectory ? 3 : 1, "/Root/src/dir", "source@as"));

        // then
        WaitUntil([&] { return env.EventsIssue("unowned destination path"); }, "unowned descendant rejected");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf(path).GetACL(), before);
        UNIT_ASSERT(!env.HasAce(path, "source@as"));
    }

    Y_UNIT_TEST_TWIN(RejectMetadataOnReplacedSequence, Grants) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer(); }, "event worker");
        auto create = MakeSequenceEvent(1, true);
        env.WriteEvent(create);
        env.WriteEvent(MakeGrantsAltered(2, "/Root/src", "sequence_created@as"));
        WaitUntil([&] { return env.HasAce("/Root/dst", "sequence_created@as"); }, "sequence ownership");
        auto drop = MakeEvent(3, "/Root/src/seq");
        drop.MutableSequenceDropped();
        const TString path = "/Root/dst/seq";
        const auto local = TSchemeObjectEventsEnv::EOrigin::Local;
        UNIT_ASSERT_VALUES_EQUAL(env.ProposeWithoutController(drop, path, local).GetStatus(), NKikimrScheme::StatusAccepted);
        UNIT_ASSERT_VALUES_EQUAL(env.ProposeWithoutController(create, path, local).GetStatus(), NKikimrScheme::StatusAccepted);

        // when
        if (Grants) {
            env.WriteEvent(MakeGrantsAltered(3, "/Root/src/seq", "unwanted@as"));
        } else {
            auto event = MakeEvent(3, "/Root/src/seq");
            auto& attr = *event.MutableUserAttributesAltered()->AddAttributes();
            attr.SetKey("team");
            attr.SetValue("replication");
            env.WriteEvent(event);
        }

        // then
        WaitUntil([&] { return env.EventsIssue("unowned destination path"); }, "metadata rejected after replacement");
        UNIT_ASSERT(!env.HasAce(path, "unwanted@as"));
        UNIT_ASSERT(!env.FindUserAttribute(path, "team"));
    }

    Y_UNIT_TEST_TWIN(RecoverCreateAfterLostResult, Sequence) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer(); }, "event worker");
        const TString path = Sequence ? "/Root/dst/seq" : "/Root/dst/dir";
        auto create = Sequence ? MakeSequenceEvent(1, true) : MakeEvent(1, "/Root/src/dir");
        if (!Sequence) {
            create.MutableDirectoryCreated();
        }
        const auto first = env.ProposeWithoutController(create, path);
        UNIT_ASSERT_VALUES_EQUAL_C(first.GetStatus(), NKikimrScheme::StatusAccepted, first.ShortDebugString());
        UNIT_ASSERT_GT(first.GetPathId(), 0);

        // when
        env.RestartSchemeShardAndController();
        env.WriteEvent(create);
        env.WriteEvent(MakeGrantsAltered(2, "/Root/src", "after_create@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "after_create@as"); }, "recovered CREATE");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf(path).GetPathId(), first.GetPathId());
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf(path).GetCreateTxId(), first.GetTxId());
        auto drop = MakeEvent(3, create.GetEntity().GetPath().GetPath());
        if (Sequence) {
            drop.MutableSequenceDropped();
        } else {
            drop.MutableDirectoryDropped();
        }
        env.WriteEvent(drop);
        WaitUntil([&] { return !env.Exists(path); }, "DROP using recovered path id");
    }

    Y_UNIT_TEST(RecoverSequenceRestartAndRejectReplacedPath) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer(); }, "event worker");
        const TString path = "/Root/dst/seq";
        auto create = MakeSequenceEvent(1, true);
        env.WriteEvent(create);
        env.WriteEvent(MakeGrantsAltered(2, "/Root/src", "created@as"));
        WaitUntil([&] { return env.HasAce("/Root/dst", "created@as"); }, "created sequence");
        const auto alter = MakeSequenceEvent(3, false);
        const auto first = env.ProposeWithoutController(alter, path);
        UNIT_ASSERT_VALUES_EQUAL_C(first.GetStatus(), NKikimrScheme::StatusAccepted, first.ShortDebugString());
        const auto version = env.SequenceVersion();
        UNIT_ASSERT_GT(version, 1);

        // when
        env.WriteEvent(alter);
        env.WriteEvent(MakeGrantsAltered(4, "/Root/src", "altered@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "altered@as"); }, "recovered ALTER");
        UNIT_ASSERT_VALUES_EQUAL(env.SequenceVersion(), version);

        // when
        auto drop = MakeEvent(5, "/Root/src/seq");
        drop.MutableSequenceDropped();
        const auto local = TSchemeObjectEventsEnv::EOrigin::Local;
        UNIT_ASSERT_VALUES_EQUAL(env.ProposeWithoutController(drop, path, local).GetStatus(), NKikimrScheme::StatusAccepted);
        UNIT_ASSERT_VALUES_EQUAL(env.ProposeWithoutController(create, path, local).GetStatus(), NKikimrScheme::StatusAccepted);
        const auto replacementVersion = env.SequenceVersion();
        env.WriteEvent(MakeSequenceEvent(5, false));

        // then
        WaitUntil([&] {
            const auto report = env.DescribeReplication();
            return AnyOf(report.GetTargets(), [](const auto& target) {
                return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                    && TStringBuf(target.GetIssues(0).message()).Contains("unowned destination path");
            });
        }, "replaced sequence rejected");
        UNIT_ASSERT_VALUES_EQUAL(env.SequenceVersion(), replacementVersion);
    }

    Y_UNIT_TEST(RecordOnlyAcceptedInternalEvents) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer(); }, "event worker");
        auto create = MakeEvent(1, "/Root/src/dir");
        create.MutableDirectoryCreated();
        const TString path = "/Root/dst/dir";

        // when
        const auto forged = env.ProposeWithoutController(create, path, TSchemeObjectEventsEnv::EOrigin::Forged);
        UNIT_ASSERT_VALUES_EQUAL(forged.GetStatus(), NKikimrScheme::StatusPreconditionFailed);
        const auto conflict = env.ProposeWithoutController(create, "/Root/dst/table");
        UNIT_ASSERT_UNEQUAL(conflict.GetStatus(), NKikimrScheme::StatusAccepted);
        const auto accepted = env.ProposeWithoutController(create, path);

        // then
        UNIT_ASSERT_VALUES_EQUAL_C(accepted.GetStatus(), NKikimrScheme::StatusAccepted, accepted.ShortDebugString());
        UNIT_ASSERT(!accepted.HasOriginalTxId());
        const auto duplicate = env.ProposeWithoutController(create, path);
        UNIT_ASSERT_VALUES_EQUAL(duplicate.GetOriginalTxId(), accepted.GetTxId());
        UNIT_ASSERT_VALUES_EQUAL(duplicate.GetPathId(), accepted.GetPathId());
        const auto mismatch = env.ProposeWithoutController(create, "/Root/dst/other");
        UNIT_ASSERT_VALUES_EQUAL(mismatch.GetStatus(), NKikimrScheme::StatusPreconditionFailed);
        UNIT_ASSERT(!env.Exists("/Root/dst/other"));

        // when
        const auto local = TSchemeObjectEventsEnv::EOrigin::Local;
        auto drop = MakeEvent(2, "/Root/src/dir");
        drop.MutableDirectoryDropped();
        UNIT_ASSERT_VALUES_EQUAL(env.ProposeWithoutController(drop, path, local).GetStatus(), NKikimrScheme::StatusAccepted);
        const auto replacement = env.ProposeWithoutController(create, path, local);
        UNIT_ASSERT_VALUES_EQUAL(replacement.GetStatus(), NKikimrScheme::StatusAccepted);
        const auto stale = env.ProposeWithoutController(create, path);

        // then
        UNIT_ASSERT_VALUES_EQUAL(stale.GetStatus(), NKikimrScheme::StatusPreconditionFailed);
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf(path).GetPathId(), replacement.GetPathId());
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
