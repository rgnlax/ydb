#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tx/ddl_gateway/tablet.h>
#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>
#include <ydb/core/tx/replication/scheme_events/replication_source/scheme_events_sender.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>

#include <iterator>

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
        appData.DdlGatewayConfig.SetJournalDatabase(Database);
        appData.SchemeEventsSenderFactory = NReplication::NSchemeEvents::CreateSchemeEventsSender;
        CreateTestBootstrapper(
            runtime,
            CreateTestTabletInfo(MakeDdlGatewayID(), TTabletTypes::DdlGateway),
            &CreateDdlGateway);
        GetGatewayGeneration();
        appData.FeatureFlags.SetEnableDdlGateway(true);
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
}

}
