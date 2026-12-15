#include "public_events.h"
#include "scheme_object_event_handlers.h"

#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/protos/subdomains.pb.h>
#include <ydb/core/scheme_object_events/database.h>
#include <ydb/core/scheme_object_events/events.h>
#include <ydb/core/scheme_object_events/protos/events.pb.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_table.h>
#include <ydb/core/tx/replication/ut_helpers/test_topic.h>
#include <ydb/core/tx/replication/ut_helpers/write_topic.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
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
    explicit TSchemeObjectEventsEnv(const NTestHelpers::TFeatureFlags& flags, bool globalConsistency = false)
        : Env(flags)
        , TableClient(Env.GetDriver())
        , TopicClient(Env.GetDriver())
    {
        auto& runtime = Env.GetRuntime();
        runtime.GetAppData().ReplicationConfig.SetSchemaSyncPollIntervalSeconds(3600);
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
        auto session = TableClient.CreateSession().ExtractValueSync();
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
        const auto result = session.GetSession().ExecuteSchemeQuery(query).ExtractValueSync();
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
    Y_UNIT_TEST(DatabaseLifecycleRequiresExplicitResourceMapping) {
        // given
        const TString endpoint = "localhost:2136";
        const TString dst = "/Root/dbdst/tenant";
        NKikimrReplication::TReplicationDefaults config;
        auto event = MakeEvent(1, "/Root/dbsrc/tenant");
        event.SetProducerId(MakeConsoleID());
        event.MutableEntity()->MutablePath()->SetPathType(NKikimrSchemeOp::EPathTypeExtSubDomain);
        auto& create = *event.MutableDatabaseCreated();
        auto& attribute = *create.AddAttributes();
        attribute.SetKey("marker");
        attribute.SetValue("unique");
        auto& storage = *create.MutableResources()->add_storage_units();
        storage.set_unit_kind("ssd");
        storage.set_count(1);
        auto& quota = *create.MutableDatabaseQuotas()->add_storage_quotas();
        quota.set_unit_kind("ssd");
        quota.set_data_size_hard_quota(1024);
        auto& compute = *create.MutableResources()->add_computational_units();
        compute.set_unit_kind("small");
        compute.set_availability_zone("iva");
        compute.set_count(2);
        const auto build = [&] {
            return FindSchemeObjectEventHandler(event.GetChangeCase())->BuildOperation(event, dst, {});
        };
        auto operation = build();
        UNIT_ASSERT(MapDatabaseResources(config, endpoint, event, dst, operation));

        // when
        auto& mapping = *config.AddDatabaseMappings();
        mapping.SetSourceEndpoint(endpoint);
        mapping.SetSourceDirectory("/Root/dbsrc");
        mapping.SetDestinationDirectory("/Root/dbdst");
        mapping.SetSourceStorageKind("ssd");
        mapping.SetDestinationStorageKind("dst-ssd");
        mapping.SetMaxStorageUnits(1);
        mapping.SetSourceComputeKind("small");
        mapping.SetDestinationComputeKind("dst-small");
        mapping.SetSourceZone("iva");
        mapping.SetDestinationZone("klg");
        mapping.SetMaxComputeUnits(2);
        UNIT_ASSERT(!MapDatabaseResources(config, endpoint, event, dst, operation));

        // then
        const auto& request = std::get<Ydb::Cms::CreateDatabaseRequest>(operation);
        UNIT_ASSERT_VALUES_EQUAL(request.path(), dst);
        UNIT_ASSERT_VALUES_EQUAL(request.attributes().at("marker"), "unique");
        UNIT_ASSERT_VALUES_EQUAL(request.resources().storage_units(0).unit_kind(), "dst-ssd");
        UNIT_ASSERT_VALUES_EQUAL(request.database_quotas().storage_quotas(0).unit_kind(), "dst-ssd");
        UNIT_ASSERT_VALUES_EQUAL(request.database_quotas().storage_quotas(0).data_size_hard_quota(), 1024);
        UNIT_ASSERT_VALUES_EQUAL(request.resources().computational_units(0).unit_kind(), "dst-small");
        UNIT_ASSERT_VALUES_EQUAL(request.resources().computational_units(0).availability_zone(), "klg");
        UNIT_ASSERT_VALUES_EQUAL(create.GetResources().storage_units(0).unit_kind(), "ssd");
        storage.set_count(2);
        operation = build();
        UNIT_ASSERT(MapDatabaseResources(config, endpoint, event, dst, operation));
        storage.set_count(1);
        operation = build();
        UNIT_ASSERT(MapDatabaseResources(config, "other:2136", event, dst, operation));
        UNIT_ASSERT(MapDatabaseResources(config, endpoint, event, "/Root/other/tenant", operation));
        UNIT_ASSERT(MapDatabaseResources(config, endpoint, event, "/Root/dbdst/another", operation));
        event.MutableDatabaseDropped();
        operation = build();
        UNIT_ASSERT(!MapDatabaseResources(config, endpoint, event, dst, operation));
        UNIT_ASSERT_VALUES_EQUAL(std::get<Ydb::Cms::RemoveDatabaseRequest>(operation).path(), dst);
        event.MutableEntity()->MutablePath()->MutablePathId()->SetLocalId(0);
        UNIT_ASSERT(MapDatabaseResources(config, endpoint, event, dst, operation));
    }

    Y_UNIT_TEST(ServerlessDatabaseRequiresAnExplicitSharedDatabaseGeneration) {
        // given
        const TString dst = "/Root/dbdst/serverless";
        const TString endpoint = "localhost:2136";
        NKikimrReplication::TReplicationDefaults config;
        auto& mapping = *config.AddDatabaseMappings();
        mapping.SetSourceEndpoint(endpoint);
        mapping.SetSourceDirectory("/Root/dbsrc");
        mapping.SetDestinationDirectory("/Root/dbdst");
        auto event = MakeEvent(1, "/Root/dbsrc/serverless");
        event.SetProducerId(MakeConsoleID());
        event.MutableEntity()->MutablePath()->SetPathType(NKikimrSchemeOp::EPathTypeExtSubDomain);
        auto& create = *event.MutableDatabaseCreated();
        create.SetSharedDatabase("/Root/dbsrc/shared");
        auto operation = FindSchemeObjectEventHandler(event.GetChangeCase())->BuildOperation(event, dst, {});

        // when
        UNIT_ASSERT(MapDatabaseResources(config, endpoint, event, dst, operation));
        mapping.SetAllowSharedResources(true);
        UNIT_ASSERT(MapDatabaseResources(config, endpoint, event, dst, operation));
        create.MutableSharedDatabaseId()->SetOwnerId(ProducerId);
        create.MutableSharedDatabaseId()->SetLocalId(15);

        // then
        UNIT_ASSERT(!MapDatabaseResources(config, endpoint, event, dst, operation));
        UNIT_ASSERT_VALUES_EQUAL(std::get<Ydb::Cms::CreateDatabaseRequest>(operation).serverless_resources().shared_database_path(),
            "/Root/dbdst/shared");
        create.SetSharedDatabase("/Root/other/shared");
        UNIT_ASSERT(MapDatabaseResources(config, endpoint, event, dst, operation));
    }

    Y_UNIT_TEST(DatabaseAlterKeepsPartialAndCombinedChanges) {
        // given
        auto event = MakeEvent(1, "/Root/src");
        auto& change = *event.MutableDatabaseSettingsChanged();
        const auto* handler = FindSchemeObjectEventHandler(event.GetChangeCase());
        UNIT_ASSERT(handler->RequiresDatabaseRoot());
        const auto build = [&] {
            return std::get<NKikimrSchemeOp::TModifyScheme>(handler->BuildOperation(event, "/Root/dst", {}));
        };

        // when
        change.SetMaxPaths(1234567);
        const auto limitsOnly = build();
        change.SetMaxShards(222);
        change.SetMaxShardsInPath(99);
        change.SetMaxChildrenInDir(77);
        change.SetTablesMetricsLevel(NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition);
        const auto combined = build();

        // then
        UNIT_ASSERT(!limitsOnly.GetSubDomain().HasTablesMetricsLevel());
        UNIT_ASSERT(!limitsOnly.GetSubDomain().GetSchemeLimits().HasMaxShards());
        UNIT_ASSERT_VALUES_EQUAL(limitsOnly.GetSubDomain().GetSchemeLimits().GetMaxPaths(), 1234567);
        UNIT_ASSERT_VALUES_EQUAL(combined.GetWorkingDir(), "/Root");
        const auto& domain = combined.GetSubDomain();
        UNIT_ASSERT_VALUES_EQUAL(domain.GetName(), "dst");
        UNIT_ASSERT_VALUES_EQUAL(domain.GetTablesMetricsLevel(), change.GetTablesMetricsLevel());
        UNIT_ASSERT_VALUES_EQUAL(domain.GetSchemeLimits().GetMaxPaths(), 1234567);
        UNIT_ASSERT_VALUES_EQUAL(domain.GetSchemeLimits().GetMaxShards(), 222);
        UNIT_ASSERT_VALUES_EQUAL(domain.GetSchemeLimits().GetMaxShardsInPath(), 99);
        UNIT_ASSERT_VALUES_EQUAL(domain.GetSchemeLimits().GetMaxChildrenInDir(), 77);
    }

    Y_UNIT_TEST(ExistingDatabaseMappingRequiresBothGenerationsAndOwner) {
        // given
        NKikimrReplication::TReplicationDefaults config;
        const TPathId destination(101, 34);
        const TPathId source(100, 33);
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterExtSubDomain);
        auto& guard = NSchemeObjectEvents::SetDatabaseReplicationOwner(tx, {});
        guard.SetSourceDatabase("/Root/src");
        guard.SetSourceEndpoint("source:2136");
        source.ToProto(guard.MutableSourceId());
        const auto matches = [&] {
            return NSchemeObjectEvents::FindExistingDatabaseMapping(config, guard, "/Root/dst", destination);
        };
        UNIT_ASSERT(!matches());

        // when
        auto& mapping = *config.AddExistingDatabaseMappings();
        mapping.SetSourceEndpoint("source:2136");
        mapping.SetSourceDatabase("/Root/src");
        mapping.SetDestinationDatabase("/Root/dst");
        source.ToProto(mapping.MutableSourceId());
        destination.ToProto(mapping.MutableDestinationId());
        UNIT_ASSERT(!matches());
        mapping.SetDestinationOwner("admin@builtin");

        // then
        UNIT_ASSERT(matches());
        mapping.MutableSourceId()->SetLocalId(99);
        UNIT_ASSERT(!matches());
        source.ToProto(mapping.MutableSourceId());
        mapping.MutableDestinationId()->SetLocalId(99);
        UNIT_ASSERT(!matches());
        destination.ToProto(mapping.MutableDestinationId());
        mapping.SetSourceEndpoint("another:2136");
        UNIT_ASSERT(!matches());
        UNIT_ASSERT(tx.GetApplyIf(0).HasPathId());
        UNIT_ASSERT_VALUES_EQUAL(tx.GetApplyIf(0).GetPathId(), 0);
    }

    Y_UNIT_TEST(DatabaseChangesUseDedicatedWireTypes) {
        // given
        const NSchemeObjectEvents::TPathKey key{TPathId(100, 33), "/Root/src", 10, NKikimrSchemeOp::EPathTypeExtSubDomain};
        NKikimrSchemeObjectEvents::TDatabaseAltered change;
        change.SetMaxPaths(1234567);

        // when
        const auto settings = NSchemeObjectEvents::MakeEvent(key, 1, change);
        const auto owner = NSchemeObjectEvents::MakeEvent(key, 2, NKikimrSchemeObjectEvents::TOwnerAltered{});
        const auto grants = NSchemeObjectEvents::MakeEvent(key, 3, NKikimrSchemeObjectEvents::TGrantsAltered{});
        const auto attributes = NSchemeObjectEvents::MakeEvent(key, 4, NKikimrSchemeObjectEvents::TUserAttributesAltered{});

        // then
        UNIT_ASSERT(settings.HasDatabaseSettingsChanged());
        UNIT_ASSERT(!settings.HasDatabaseAltered());
        UNIT_ASSERT(owner.HasDatabaseOwnerAltered());
        UNIT_ASSERT(grants.HasDatabaseGrantsAltered());
        UNIT_ASSERT(attributes.HasDatabaseUserAttributesAltered());
        UNIT_ASSERT(!FindSchemeObjectEventHandler(NKikimrSchemeObjectEvents::TEvent::kDatabaseAltered));
    }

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
