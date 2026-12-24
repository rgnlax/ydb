#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/ddl_gateway/tablet.h>
#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>
#include <ydb/core/tx/replication/scheme_events/replication_source/scheme_events_sender.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/public/api/protos/ydb_value.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>

#include <iterator>
#include <string>

namespace NKikimr::NDdlGateway {

namespace {

using NKikimrReplicationSchemeEvents::EEventType;
using NKikimrReplicationSchemeEvents::TEvent;

const TString Database = "/Root";
const TString TopicPath = "/Root/scheme_events_gateway";

const TString CreateIndexedTableQuery =
    "CREATE TABLE orders (id Uint64, name Utf8, INDEX by_name GLOBAL ON (name), PRIMARY KEY (id))";

class TEventDeliveryStand {
public:
    TEventDeliveryStand()
        : TopicClient(Env.GetDriver())
    {
        const auto created = TopicClient.CreateTopic(
            TopicPath,
            NYdb::NTopic::TCreateTopicSettings().PartitioningSettings(1, 1)).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        ReadSession = TopicClient.CreateReadSession(NYdb::NTopic::TReadSessionSettings()
            .WithoutConsumer()
            .AppendTopics(NYdb::NTopic::TTopicReadSettings(TopicPath).AppendPartitionIds(0)));

        auto& runtime = Env.GetRuntime();
        auto& appData = runtime.GetAppData();
        appData.DdlGatewayConfig.AddJournalDatabases(Database);
        appData.SchemeEventsSenderFactory = NReplication::NSchemeEvents::CreateSchemeEventsSender;
        appData.FeatureFlags.SetEnableDdlGateway(true);
        CreateTestBootstrapper(
            runtime,
            CreateTestTabletInfo(MakeDdlGatewayID(), TTabletTypes::DdlGateway),
            &CreateDdlGateway);
        GetGatewayGeneration();
    }

    ~TEventDeliveryStand() {
        ReadSession->Close(TDuration::Seconds(10));
    }

    void RestartGateway() {
        const ui64 generation = GetGatewayGeneration();
        Env.SendAsync(MakeDdlGatewayID(), new TEvents::TEvPoison());
        while (GetGatewayGeneration() == generation) {
            Sleep(TDuration::MilliSeconds(100));
        }
    }

    void ExecuteDdl(const TString& query) {
        NYdb::NQuery::TQueryClient client(Env.GetDriver());
        const auto status = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(status.IsSuccess(), query << ": " << status.GetIssues().ToString());
    }

    void LimitJournal(ui64 maxEntries) {
        TControlBoard::SetValue(maxEntries, Env.GetRuntime().GetAppData().Icb->DdlGatewayControls.JournalMaxEntries);
    }

    void EnableReading(bool isEnabled) {
        TControlBoard::SetValue(
            isEnabled, Env.GetRuntime().GetAppData().Icb->ReplicationControls.SchemeEvents.Enabled);
    }

    void ReplaceTable(const std::string& source, const std::string& destination) {
        NYdb::NTable::TTableClient client(Env.GetDriver());
        const auto session = client.CreateSession().GetValueSync();
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
        const auto status = session.GetSession().RenameTables({
            NYdb::NTable::TRenameItem(source, destination).SetReplaceDestination(),
        }).GetValueSync();
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
    }

    TVector<TEvent> WaitForEvents(TStringBuf objectName, EEventType lastType, size_t lastTypeCount = 1) {
        const auto deadline = TInstant::Now() + TDuration::Seconds(60);
        for (;;) {
            ReadNewEvents();
            TVector<TEvent> found;
            CopyIf(Events.begin(), Events.end(), std::back_inserter(found), [&](const TEvent& event) {
                return TStringBuf(event.GetEntity().GetPath()).Contains(objectName);
            });
            const auto count = CountIf(found, [&](const TEvent& event) { return event.GetEventType() == lastType; });
            if (static_cast<size_t>(count) >= lastTypeCount) {
                return found;
            }
            UNIT_ASSERT_C(
                TInstant::Now() < deadline,
                "No " << NKikimrReplicationSchemeEvents::EEventType_Name(lastType) << ", received " << found.size());
            Sleep(TDuration::MilliSeconds(100));
        }
    }

private:
    ui64 GetGatewayGeneration() {
        auto& runtime = Env.GetRuntime();
        const auto client = runtime.AllocateEdgeActor();
        NTabletPipe::TClientConfig config;
        config.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        runtime.Register(NTabletPipe::CreateClient(client, MakeDdlGatewayID(), config));
        return runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(client)->Get()->Generation;
    }

    void ReadNewEvents() {
        while (auto event = ReadSession->GetEvent()) {
            if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                start->Confirm(0);
            } else if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                for (const auto& message : data->GetMessages()) {
                    UNIT_ASSERT(Events.emplace_back().ParseFromString(TString(message.GetData())));
                }
            } else if (auto* closed = std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                UNIT_FAIL(closed->DebugString());
            }
        }
    }

    NReplication::NTestHelpers::TEnv<> Env;
    NYdb::NTopic::TTopicClient TopicClient;
    std::shared_ptr<NYdb::NTopic::IReadSession> ReadSession;
    TVector<TEvent> Events;
};

}

Y_UNIT_TEST_SUITE(TDdlGatewayEventDeliveryTest) {
    Y_UNIT_TEST(ShouldDeliverEveryLimitWhenResourcePoolIsAlteredTwice) {
        // given
        TEventDeliveryStand stand;
        stand.ExecuteDdl("CREATE RESOURCE POOL pool27 WITH (CONCURRENT_QUERY_LIMIT = 5, QUEUE_SIZE = 100)");

        // when
        stand.ExecuteDdl("ALTER RESOURCE POOL pool27 SET (CONCURRENT_QUERY_LIMIT = 3)");
        stand.ExecuteDdl("ALTER RESOURCE POOL pool27 SET (CONCURRENT_QUERY_LIMIT = 2)");

        // then
        const auto events = stand.WaitForEvents("/pool27", NKikimrReplicationSchemeEvents::RESOURCE_POOL_ALTERED, 2);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 3u);
        UNIT_ASSERT(events[0].HasResourcePoolCreated());
        UNIT_ASSERT_VALUES_EQUAL(events[0].GetResourcePoolCreated().GetDatabase().GetPath(), Database);
        for (const auto& [index, limit] : {std::pair{1, "3"}, std::pair{2, "2"}}) {
            const auto& changes = events[index].GetResourcePoolAltered().GetChanges().GetProperties();
            UNIT_ASSERT_VALUES_EQUAL(changes.size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(changes.at("concurrent_query_limit"), limit);
        }
    }

    Y_UNIT_TEST(ShouldDeliverTableWithIndexWhenItIsCreatedAndDropped) {
        // given
        TEventDeliveryStand stand;

        // when
        stand.ExecuteDdl(CreateIndexedTableQuery);
        stand.ExecuteDdl("DROP TABLE orders");

        // then
        const auto events = stand.WaitForEvents("/orders", NKikimrReplicationSchemeEvents::TABLE_DROPPED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(events[0].GetTableCreated().GetDefinition().ColumnsSize(), 2u);
        UNIT_ASSERT_GT(events[0].GetCreatedVersion().GetStep(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(events[1].GetIndexCreated().GetName(), "by_name");
        UNIT_ASSERT_VALUES_EQUAL(events[1].GetIndexCreated().GetTable().GetId(), events[0].GetEntity().GetId());
        UNIT_ASSERT_VALUES_EQUAL(events[2].GetEntity().GetId(), events[0].GetEntity().GetId());
    }

    Y_UNIT_TEST(ShouldDeliverIndexWhenItIsAddedToTable) {
        // given
        TEventDeliveryStand stand;
        stand.ExecuteDdl("CREATE TABLE orders (id Uint64, name Utf8, PRIMARY KEY (id))");

        // when
        stand.ExecuteDdl("ALTER TABLE orders ADD INDEX by_name GLOBAL ON (name)");

        // then
        const auto events = stand.WaitForEvents("/orders", NKikimrReplicationSchemeEvents::INDEX_CREATED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(events[1].GetEntity().GetPath(), "/Root/orders/by_name");
    }

    Y_UNIT_TEST(ShouldPublishEveryObjectAgainWhenEventsAreLost) {
        // given
        TEventDeliveryStand stand;
        stand.ExecuteDdl(CreateIndexedTableQuery);
        stand.WaitForEvents("/orders", NKikimrReplicationSchemeEvents::INDEX_CREATED);
        stand.LimitJournal(1);
        stand.EnableReading(false);

        // when
        stand.ExecuteDdl("CREATE VIEW report WITH (security_invoker = TRUE) AS SELECT 1");
        stand.ExecuteDdl("CREATE VIEW summary WITH (security_invoker = TRUE) AS SELECT 2");
        stand.ExecuteDdl("DROP VIEW report");
        stand.EnableReading(true);

        // then
        const auto resync = stand.WaitForEvents(Database, NKikimrReplicationSchemeEvents::RESYNC_FINISHED);
        UNIT_ASSERT_VALUES_EQUAL(CountIf(resync, [](const TEvent& event) { return event.HasTableUpserted(); }), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountIf(resync, [](const TEvent& event) { return event.HasIndexUpserted(); }), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountIf(resync, [](const TEvent& event) { return event.HasViewUpserted(); }), 1);
    }

    Y_UNIT_TEST(ShouldDeliverEveryEventOnceWhenGatewayIsRestarted) {
        // given
        TEventDeliveryStand stand;
        stand.ExecuteDdl("CREATE RESOURCE POOL pool27 WITH (CONCURRENT_QUERY_LIMIT = 5)");
        stand.WaitForEvents("/pool27", NKikimrReplicationSchemeEvents::RESOURCE_POOL_CREATED);

        // when
        stand.RestartGateway();
        stand.ExecuteDdl("ALTER RESOURCE POOL pool27 SET (CONCURRENT_QUERY_LIMIT = 2)");

        // then
        const auto events = stand.WaitForEvents("/pool27", NKikimrReplicationSchemeEvents::RESOURCE_POOL_ALTERED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2u);
        UNIT_ASSERT_LT(events[0].GetEventId().GetSeqNo(), events[1].GetEventId().GetSeqNo());
    }

    Y_UNIT_TEST(ShouldDeliverChangefeedAndIndexEventsWhenTableIsAltered) {
        // given
        TEventDeliveryStand stand;
        stand.ExecuteDdl(CreateIndexedTableQuery);

        // when
        stand.ExecuteDdl("ALTER TABLE orders ADD CHANGEFEED changes WITH (MODE = 'UPDATES', FORMAT = 'JSON')");
        stand.ExecuteDdl("ALTER TABLE orders DROP CHANGEFEED changes");
        stand.ExecuteDdl("ALTER TABLE orders RENAME INDEX by_name TO by_title");
        stand.ExecuteDdl("ALTER TABLE orders DROP INDEX by_title");

        // then
        const auto events = stand.WaitForEvents("/orders", NKikimrReplicationSchemeEvents::INDEX_DROPPED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 6u);
        UNIT_ASSERT_VALUES_EQUAL(events[2].GetChangefeedCreated().GetName(), "changes");
        UNIT_ASSERT(events[2].GetChangefeedCreated().GetDefinition().GetEnabled());
        UNIT_ASSERT_VALUES_EQUAL(events[2].GetChangefeedCreated().GetTable().GetId(), events[0].GetEntity().GetId());
        UNIT_ASSERT_VALUES_EQUAL(events[3].GetChangefeedDropped().GetName(), "changes");
        UNIT_ASSERT_VALUES_EQUAL(events[4].GetIndexRenamed().GetName(), "by_name");
        UNIT_ASSERT_VALUES_EQUAL(events[4].GetIndexRenamed().GetNewName(), "by_title");
        UNIT_ASSERT_VALUES_EQUAL(events[5].GetEntity().GetId(), events[4].GetEntity().GetId());
        UNIT_ASSERT(events[5].GetIndexDropped().GetIndexType() == NKikimrSchemeOp::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(ShouldDeliverEveryChangeWhenTableIsAlteredTruncatedAndRenamed) {
        // given
        TEventDeliveryStand stand;
        stand.ExecuteDdl(CreateIndexedTableQuery);

        // when
        stand.ExecuteDdl("ALTER TABLE orders ADD COLUMN amount Int32");
        stand.ExecuteDdl("ALTER TABLE orders ADD COLUMN price Int32 DEFAULT 5");
        stand.ExecuteDdl("TRUNCATE TABLE orders");
        stand.ExecuteDdl("ALTER TABLE orders RENAME TO archive");

        // then
        const auto moved = stand.WaitForEvents("archive", NKikimrReplicationSchemeEvents::TABLE_MOVED);
        const auto events = stand.WaitForEvents("/orders", NKikimrReplicationSchemeEvents::TABLE_TRUNCATED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 5u);
        UNIT_ASSERT_VALUES_EQUAL(events[2].GetTableAltered().GetChanges().GetAddedColumns(0).GetName(), "amount");
        const auto& constraints = events[3].GetColumnConstraintsChanged().GetChanges();
        UNIT_ASSERT(constraints.GetBackfill());
        UNIT_ASSERT_VALUES_EQUAL(constraints.GetColumns(0).GetName(), "price");
        UNIT_ASSERT_VALUES_EQUAL(constraints.GetColumns(0).GetDefaultFromLiteral().value().int32_value(), 5);
        UNIT_ASSERT(events[4].HasTableTruncated());
        UNIT_ASSERT_VALUES_EQUAL(moved.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(moved[0].GetTableMoved().GetPreviousTable().GetId(), events[0].GetEntity().GetId());
    }

    Y_UNIT_TEST(ShouldDeliverViewAndTopicEvents) {
        // given
        TEventDeliveryStand stand;

        // when
        stand.ExecuteDdl("CREATE VIEW report WITH (security_invoker = TRUE) AS SELECT 1");
        stand.ExecuteDdl("DROP VIEW report");
        stand.ExecuteDdl("CREATE TOPIC inbox (CONSUMER reader)");
        stand.ExecuteDdl("ALTER TOPIC inbox SET (retention_period = Interval('PT1H'))");
        stand.ExecuteDdl("DROP TOPIC inbox");

        // then
        const auto views = stand.WaitForEvents("report", NKikimrReplicationSchemeEvents::VIEW_DROPPED);
        UNIT_ASSERT_VALUES_EQUAL(views.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(views[0].GetViewCreated().GetDefinition().GetQueryText(), "SELECT 1");
        const auto topics = stand.WaitForEvents("inbox", NKikimrReplicationSchemeEvents::TOPIC_DROPPED);
        UNIT_ASSERT_VALUES_EQUAL(topics.size(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(topics[0].GetTopicCreated().GetDefinition().ConsumersSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(topics[1].GetTopicAltered().GetChanges().GetLifetimeSeconds(), 3600);
    }

    Y_UNIT_TEST(ShouldDeliverDirectoryAndSequenceWhenTableIsCreatedInNewDirectory) {
        // given
        TEventDeliveryStand stand;
        stand.ExecuteDdl("CREATE TABLE `shop/parts` (id Serial, name Utf8, PRIMARY KEY (id))");

        // when
        stand.ExecuteDdl("ALTER SEQUENCE `/Root/shop/parts/_serial_column_id` RESTART WITH 27");

        // then
        const auto events = stand.WaitForEvents("/shop", NKikimrReplicationSchemeEvents::SEQUENCE_ALTERED);
        const auto* directory = FindIfPtr(events, [](const TEvent& event) { return event.HasDirectoryCreated(); });
        UNIT_ASSERT(directory);
        UNIT_ASSERT_VALUES_EQUAL(directory->GetEntity().GetPath(), "/Root/shop");
        UNIT_ASSERT_VALUES_EQUAL(events.back().GetSequenceAltered().GetName(), "_serial_column_id");
        UNIT_ASSERT_VALUES_EQUAL(events.back().GetSequenceAltered().GetChanges().GetNextValue(), 27);
    }

    Y_UNIT_TEST(ShouldDeliverDroppedAndMovedTableWhenRenameReplacesDestination) {
        // given
        TEventDeliveryStand stand;
        stand.ExecuteDdl("CREATE TABLE orders (id Uint64, PRIMARY KEY (id))");
        stand.ExecuteDdl("CREATE TABLE draft (id Uint64, PRIMARY KEY (id))");
        const auto created = stand.WaitForEvents("/orders", NKikimrReplicationSchemeEvents::TABLE_CREATED);

        // when
        stand.ReplaceTable("/Root/draft", "/Root/orders");

        // then
        const auto events = stand.WaitForEvents("/orders", NKikimrReplicationSchemeEvents::TABLE_MOVED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 3u);
        UNIT_ASSERT(events[1].HasTableDropped());
        UNIT_ASSERT_VALUES_EQUAL(events[1].GetEntity().GetId(), created[0].GetEntity().GetId());
        UNIT_ASSERT_VALUES_UNEQUAL(events[2].GetEntity().GetId(), created[0].GetEntity().GetId());
    }
}

}
