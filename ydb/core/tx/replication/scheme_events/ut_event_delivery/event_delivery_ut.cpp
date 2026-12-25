#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/protos/base.pb.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/replication_source/replication_source.h>
#include <ydb/core/tx/replication/scheme_events/replication_source/scheme_events_sender.h>
#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/library/aclib/protos/acl/acl.pb.h>
#include <ydb/public/api/protos/ydb_value.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>

#include <atomic>
#include <iterator>
#include <optional>
#include <utility>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::EEntityType;
using NKikimrReplicationSchemeEvents::EEventType;
using NKikimrReplicationSchemeEvents::TEvent;

const TString Database = "/Root";
const TString TopicPath = "/Root/scheme_events_outbox";
constexpr TStringBuf PoolName = "/pool27";
constexpr TStringBuf TableName = "/orders";
constexpr TStringBuf AnyObject = "";

const TString CreateIndexedTableQuery = R"(
    CREATE TABLE orders (
        id Uint64,
        name Utf8,
        INDEX by_name GLOBAL ON (name),
        PRIMARY KEY (id)
    )
)";

template <typename TPredicate>
void WaitFor(TPredicate&& predicate, TStringBuf description) {
    const auto deadline = TInstant::Now() + TDuration::Seconds(60);
    while (!predicate()) {
        UNIT_ASSERT_C(TInstant::Now() < deadline, "Timed out waiting for " << description);
        Sleep(TDuration::MilliSeconds(100));
    }
}

NTestHelpers::TFeatureFlags MakeFeatureFlags() {
    NTestHelpers::TFeatureFlags flags;
    flags.FeatureFlags.SetEnableResourcePools(true);
    flags.FeatureFlags.SetEnableSchemeShardTxEventLog(true);
    return flags;
}

auto HasType(EEventType type) {
    return [type](const TEvent& event) {
        return event.GetEventType() == type;
    };
}

TString GetPathOrId(const NKikimrReplicationSchemeEvents::TEntityRef& entity) {
    return entity.HasPath() ? entity.GetPath() : entity.GetId();
}

class TRefusingTopicWriter final : public ITopicWriter {
public:
    TRefusingTopicWriter(
        std::shared_ptr<const ITopicWriter> writer,
        EEventType refusedType,
        std::shared_ptr<const std::atomic<bool>> isRefusing)
        : Writer(std::move(writer))
        , RefusedType(refusedType)
        , IsRefusing(std::move(isRefusing))
    {
    }

    NActors::async<TWriteResult> Write(ui64 seqNo, TString data, TDuration timeout) const override {
        TEvent event;
        UNIT_ASSERT(event.ParseFromString(data));
        if (*IsRefusing && event.GetEventType() == RefusedType) {
            co_return TError{Ydb::StatusIds::UNAVAILABLE, "refused"};
        }
        co_return co_await Writer->Write(seqNo, std::move(data), timeout);
    }

    NActors::async<TLastEventResult> FindLastEvent(TDuration timeout) const override {
        co_return co_await Writer->FindLastEvent(timeout);
    }

private:
    const std::shared_ptr<const ITopicWriter> Writer;
    const EEventType RefusedType;
    const std::shared_ptr<const std::atomic<bool>> IsRefusing;
};

class TReceivedSchema {
public:
    explicit TReceivedSchema(const TVector<TEvent>& events) {
        for (const auto& event : events) {
            Apply(event);
        }
    }

    bool Contains(const TString& path) const {
        return AnyOf(ObjectById, [&](const auto& item) {
            return item.second.Path == path;
        });
    }

    bool HasMember(const TString& group, const TString& member) const {
        return Members.contains(std::pair(group, member));
    }

private:
    struct TReceivedObject {
        TString Path;
        EEntityType Type = NKikimrReplicationSchemeEvents::ENTITY_TYPE_UNSPECIFIED;
    };

    static bool IsSameOrInside(TStringBuf path, TStringBuf container) {
        return path.SkipPrefix(container) && (path.empty() || path.StartsWith('/'));
    }

    static bool IsCoveredBy(const TReceivedObject& object, const TReceivedObject& vanished) {
        return vanished.Type == NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE
            ? IsSameOrInside(object.Path, vanished.Path)
            : object.Path == vanished.Path;
    }

    void Apply(const TEvent& event) {
        const TString type(NKikimrReplicationSchemeEvents::EEventType_Name(event.GetEventType()));
        const auto& entity = event.GetEntity();
        if (event.HasResyncStarted()) {
            ResyncId = event.GetResyncStarted().GetResyncId();
            UpsertedIds.clear();
            UpsertedMembers.clear();
        } else if (event.HasResyncFinished()) {
            FinishResync(event.GetResyncFinished());
        } else if (event.HasTableMoved()) {
            Move(event.GetTableMoved().GetPreviousTable().GetId(), entity);
        } else if (event.HasGroupAltered()) {
            ChangeMembers(event.GetGroupAltered());
        } else if (type.EndsWith("_UPSERTED")) {
            AddObject(entity);
            UpsertedIds.insert(entity.GetId());
        } else if (type.EndsWith("_CREATED")) {
            AddObject(entity);
        } else if (type.EndsWith("_DROPPED")) {
            EraseNodesIf(ObjectById, [path = GetPathOrId(entity)](const auto& item) {
                return IsSameOrInside(item.second.Path, path);
            });
        }
    }

    void AddObject(const NKikimrReplicationSchemeEvents::TEntityRef& entity) {
        ObjectById[entity.GetId()] = {GetPathOrId(entity), entity.GetType()};
    }

    void ChangeMembers(const NKikimrReplicationSchemeEvents::TGroupAltered& altered) {
        const std::pair<TString, TString> member(altered.GetName(), altered.GetChanges().GetMember());
        if (altered.GetChanges().GetAdd()) {
            Members.insert(member);
            UpsertedMembers.insert(member);
        } else {
            Members.erase(member);
        }
    }

    void FinishResync(const NKikimrReplicationSchemeEvents::TResyncFinished& finished) {
        UNIT_ASSERT_VALUES_EQUAL(finished.GetResyncId(), ResyncId);
        UNIT_ASSERT_VALUES_EQUAL(finished.GetUpsertedCount(), UpsertedIds.size());
        TVector<TReceivedObject> vanishedObjects;
        for (const auto& vanished : finished.GetVanished()) {
            if (const auto* object = ObjectById.FindPtr(vanished.GetId())) {
                vanishedObjects.push_back(*object);
            }
        }
        EraseNodesIf(ObjectById, [&](const auto& item) {
            return !UpsertedIds.contains(item.first) && !AnyOf(vanishedObjects, [&](const auto& vanished) {
                return IsCoveredBy(item.second, vanished);
            });
        });
        Members = UpsertedMembers;
    }

    void Move(const TString& previousId, const NKikimrReplicationSchemeEvents::TEntityRef& entity) {
        const auto* found = ObjectById.FindPtr(previousId);
        UNIT_ASSERT_C(found, "Moved table " << entity.GetPath() << " has not been received");
        const TString previousPath = found->Path;
        for (auto& [_, object] : ObjectById) {
            if (IsSameOrInside(object.Path, previousPath)) {
                object.Path = entity.GetPath() + object.Path.substr(previousPath.size());
            }
        }
        ObjectById.erase(previousId);
        AddObject(entity);
    }

    THashMap<TString, TReceivedObject> ObjectById;
    THashSet<TString> UpsertedIds;
    THashSet<std::pair<TString, TString>> Members;
    THashSet<std::pair<TString, TString>> UpsertedMembers;
    ui64 ResyncId = 0;
};

class TSchemeEventsStand {
public:
    TSchemeEventsStand()
        : Env(MakeFeatureFlags())
        , SchemeShardId(Env.GetSchemeshardId(Database))
        , TopicClient(Env.GetDriver())
    {
        const auto created = TopicClient.CreateTopic(
            TopicPath,
            NYdb::NTopic::TCreateTopicSettings().PartitioningSettings(1, 1)).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        ReadSession = TopicClient.CreateReadSession(NYdb::NTopic::TReadSessionSettings()
            .WithoutConsumer()
            .AppendTopics(NYdb::NTopic::TTopicReadSettings(TopicPath).AppendPartitionIds(0)));
    }

    ~TSchemeEventsStand() {
        StopReplicationSource();
        ReadSession->Close(TDuration::Seconds(10));
    }

    void StartReplicationSource(std::optional<EEventType> refusedType = std::nullopt) {
        auto& runtime = Env.GetRuntime();
        TopicWriterActor = runtime.Register(CreateTopicWriterActor({
            .Database = Database,
            .TopicPath = TopicPath,
            .ProducerId = TStringBuilder() << "schemeshard-" << SchemeShardId,
        }));
        std::shared_ptr<const ITopicWriter> topicWriter = std::make_shared<TTopicWriterClient>(TopicWriterActor);
        if (refusedType) {
            IsRefusing = std::make_shared<std::atomic<bool>>(true);
            topicWriter = std::make_shared<TRefusingTopicWriter>(topicWriter, *refusedType, IsRefusing);
        }
        ReplicationSourceActor = runtime.Register(CreateReplicationSource(SchemeShardId, Database, {
            .SchemeShard = std::make_shared<TSchemeShardClient>(SchemeShardId, Database),
            .TopicWriter = topicWriter,
        }));
    }

    void StopReplicationSource() {
        for (auto* actor : {&ReplicationSourceActor, &TopicWriterActor}) {
            if (*actor) {
                Env.SendAsync(*actor, new NActors::TEvents::TEvPoison());
                *actor = {};
            }
        }
    }

    void AcceptRefusedEvents() {
        *IsRefusing = false;
    }

    void SetMaxLogEntries(ui64 maxEntries) {
        auto& controls = Env.GetRuntime().GetAppData().Icb->SchemeShardControls;
        TControlBoard::SetValue(maxEntries, controls.TxEventLogMaxEntries);
    }

    void LetSchemeShardStartSender() {
        Env.GetRuntime().GetAppData().SchemeEventsSenderFactory = CreateSchemeEventsSender;
        RestartSchemeShard();
    }

    void RestartSchemeShard() {
        const ui64 generation = GetSchemeShardGeneration();
        Env.SendAsync(SchemeShardId, new NActors::TEvents::TEvPoison());
        WaitFor([&] {
            return GetSchemeShardGeneration() > generation;
        }, "a new SchemeShard generation");
    }

    void ExecuteSchemeQuery(const TString& query) {
        NYdb::NTable::TTableClient client(Env.GetDriver());
        const auto status = client.RetryOperationSync([&](NYdb::NTable::TSession session) {
            return session.ExecuteSchemeQuery(query).GetValueSync();
        });
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
    }

    TVector<TEvent> WaitForEvents(TStringBuf objectName, EEventType lastType, size_t lastTypeCount = 1) {
        TVector<TEvent> events;
        WaitFor([&] {
            ReadNewEvents();
            events = GetEvents(objectName);
            return static_cast<size_t>(CountIf(events, HasType(lastType))) >= lastTypeCount;
        }, NKikimrReplicationSchemeEvents::EEventType_Name(lastType));
        return events;
    }

private:
    ui64 GetSchemeShardGeneration() {
        auto& runtime = Env.GetRuntime();
        const auto client = runtime.AllocateEdgeActor();
        NTabletPipe::TClientConfig config;
        config.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        runtime.Register(NTabletPipe::CreateClient(client, SchemeShardId, config));
        return runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(client)->Get()->Generation;
    }

    void ReadNewEvents() {
        while (auto event = ReadSession->GetEvent()) {
            if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                start->Confirm(0);
            } else if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                for (const auto& message : data->GetMessages()) {
                    CollectEvent(TString(message.GetData()));
                }
            } else if (auto* closed = std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                UNIT_FAIL(closed->DebugString());
            }
        }
    }

    void CollectEvent(const TString& message) {
        UNIT_ASSERT(Events.emplace_back().ParseFromString(message));
    }

    TVector<TEvent> GetEvents(TStringBuf objectName) const {
        TVector<TEvent> found;
        CopyIf(Events.begin(), Events.end(), std::back_inserter(found), [&](const TEvent& event) {
            return TStringBuf(GetPathOrId(event.GetEntity())).Contains(objectName);
        });
        return found;
    }

    NTestHelpers::TEnv<> Env;
    const ui64 SchemeShardId;
    NYdb::NTopic::TTopicClient TopicClient;
    std::shared_ptr<NYdb::NTopic::IReadSession> ReadSession;
    NActors::TActorId TopicWriterActor;
    NActors::TActorId ReplicationSourceActor;
    std::shared_ptr<std::atomic<bool>> IsRefusing;
    TVector<TEvent> Events;
};

void PrepareLostSchema(TSchemeEventsStand& stand) {
    stand.SetMaxLogEntries(1);
    stand.ExecuteSchemeQuery(CreateIndexedTableQuery);
    stand.ExecuteSchemeQuery("CREATE TOPIC inbox (CONSUMER reader)");
    stand.ExecuteSchemeQuery("CREATE VIEW report WITH (security_invoker = TRUE) AS SELECT 1");
    stand.SetMaxLogEntries(1000);
}

}

Y_UNIT_TEST_SUITE(TSchemeEventDeliveryTest) {
    Y_UNIT_TEST(ShouldDeliverDefinitionWhenResourcePoolIsCreated) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();

        // when
        stand.ExecuteSchemeQuery("CREATE RESOURCE POOL pool27 WITH (CONCURRENT_QUERY_LIMIT = 5)");

        // then
        const auto events = stand.WaitForEvents(PoolName, NKikimrReplicationSchemeEvents::RESOURCE_POOL_CREATED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1u);
        UNIT_ASSERT_GT(events[0].GetCreatedVersion().GetStep(), 0u);
        const auto& created = events[0].GetResourcePoolCreated();
        UNIT_ASSERT_VALUES_EQUAL(created.GetName(), "pool27");
        UNIT_ASSERT_VALUES_EQUAL(created.GetDatabase().GetPath(), Database);
        UNIT_ASSERT_VALUES_EQUAL(created.GetDefinition().GetProperties().at("concurrent_query_limit"), "5");
    }

    Y_UNIT_TEST(ShouldDeliverEveryLimitWhenResourcePoolIsAlteredTwiceWhileSourceIsDown) {
        // given
        TSchemeEventsStand stand;
        stand.ExecuteSchemeQuery(
            "CREATE RESOURCE POOL pool27 WITH (CONCURRENT_QUERY_LIMIT = 5, QUEUE_SIZE = 100)");
        stand.ExecuteSchemeQuery("ALTER RESOURCE POOL pool27 SET (CONCURRENT_QUERY_LIMIT = 3)");
        stand.ExecuteSchemeQuery("ALTER RESOURCE POOL pool27 SET (CONCURRENT_QUERY_LIMIT = 2)");

        // when
        stand.StartReplicationSource();

        // then
        const auto events = stand.WaitForEvents(PoolName, NKikimrReplicationSchemeEvents::RESOURCE_POOL_ALTERED, 2);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 3u);
        UNIT_ASSERT(events[0].HasResourcePoolCreated());
        for (const auto& [index, limit] : {std::pair{1, "3"}, std::pair{2, "2"}}) {
            const auto& changes = events[index].GetResourcePoolAltered().GetChanges().GetProperties();
            UNIT_ASSERT_VALUES_EQUAL(changes.size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(changes.at("concurrent_query_limit"), limit);
        }
    }

    Y_UNIT_TEST(ShouldDeliverDroppedWhenResourcePoolIsDropped) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();
        stand.ExecuteSchemeQuery("CREATE RESOURCE POOL pool27 WITH (CONCURRENT_QUERY_LIMIT = 5)");

        // when
        stand.ExecuteSchemeQuery("DROP RESOURCE POOL pool27");

        // then
        const auto events = stand.WaitForEvents(PoolName, NKikimrReplicationSchemeEvents::RESOURCE_POOL_DROPPED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(events[0].GetEntity().GetId(), events[1].GetEntity().GetId());
        UNIT_ASSERT_VALUES_EQUAL(events[1].GetResourcePoolDropped().GetName(), "pool27");
    }

    Y_UNIT_TEST(ShouldDeliverTableAndIndexWhenIndexedTableIsCreated) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();

        // when
        stand.ExecuteSchemeQuery(CreateIndexedTableQuery);

        // then
        const auto events = stand.WaitForEvents(TableName, NKikimrReplicationSchemeEvents::INDEX_CREATED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(events[0].GetTableCreated().GetName(), "orders");
        UNIT_ASSERT_VALUES_EQUAL(events[0].GetTableCreated().GetDefinition().ColumnsSize(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(events[1].GetIndexCreated().GetName(), "by_name");
        UNIT_ASSERT_VALUES_EQUAL(events[1].GetIndexCreated().GetTable().GetId(), events[0].GetEntity().GetId());
        UNIT_ASSERT_LT(events[0].GetEventId().GetSeqNo(), events[1].GetEventId().GetSeqNo());
    }

    Y_UNIT_TEST(ShouldDeliverEveryEventOnceWhenSourceIsRestartedBetweenTableAndIndex) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource(NKikimrReplicationSchemeEvents::INDEX_CREATED);
        stand.ExecuteSchemeQuery(CreateIndexedTableQuery);
        stand.WaitForEvents(TableName, NKikimrReplicationSchemeEvents::TABLE_CREATED);
        stand.StopReplicationSource();

        // when
        stand.StartReplicationSource();

        // then
        const auto events = stand.WaitForEvents(TableName, NKikimrReplicationSchemeEvents::INDEX_CREATED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2u);
        UNIT_ASSERT(events[0].HasTableCreated());
        UNIT_ASSERT(events[1].HasIndexCreated());
    }

    Y_UNIT_TEST(ShouldDeliverOneEventWhenIndexedTableIsDropped) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();
        stand.ExecuteSchemeQuery(CreateIndexedTableQuery);

        // when
        stand.ExecuteSchemeQuery("DROP TABLE orders");

        // then
        const auto events = stand.WaitForEvents(TableName, NKikimrReplicationSchemeEvents::TABLE_DROPPED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(events[2].GetTableDropped().GetName(), "orders");
    }

    Y_UNIT_TEST(ShouldDeliverChangefeedAndIndexEventsWhenTableIsAltered) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();
        stand.ExecuteSchemeQuery(CreateIndexedTableQuery);

        // when
        stand.ExecuteSchemeQuery("ALTER TABLE orders ADD CHANGEFEED changes WITH (MODE = 'UPDATES', FORMAT = 'JSON')");
        stand.ExecuteSchemeQuery("ALTER TABLE orders DROP CHANGEFEED changes");
        stand.ExecuteSchemeQuery("ALTER TABLE orders DROP INDEX by_name");

        // then
        const auto events = stand.WaitForEvents(TableName, NKikimrReplicationSchemeEvents::INDEX_DROPPED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 5u);
        UNIT_ASSERT_VALUES_EQUAL(events[2].GetChangefeedCreated().GetName(), "changes");
        UNIT_ASSERT(events[2].GetChangefeedCreated().GetDefinition().GetEnabled());
        UNIT_ASSERT_VALUES_EQUAL(events[2].GetChangefeedCreated().GetTable().GetId(), events[0].GetEntity().GetId());
        UNIT_ASSERT_VALUES_EQUAL(events[3].GetChangefeedDropped().GetName(), "changes");
        UNIT_ASSERT_VALUES_EQUAL(events[4].GetIndexDropped().GetName(), "by_name");
        UNIT_ASSERT(events[4].GetIndexDropped().GetIndexType() == NKikimrSchemeOp::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(ShouldDeliverEveryChangeWhenTableIsAlteredTruncatedAndRenamed) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();
        stand.ExecuteSchemeQuery(CreateIndexedTableQuery);

        // when
        stand.ExecuteSchemeQuery("ALTER TABLE orders ADD COLUMN amount Int32");
        stand.ExecuteSchemeQuery("ALTER TABLE orders ADD COLUMN price Int32 DEFAULT 5");
        stand.ExecuteSchemeQuery("TRUNCATE TABLE orders");
        stand.ExecuteSchemeQuery("ALTER TABLE orders RENAME TO archive");

        // then
        const auto moved = stand.WaitForEvents("archive", NKikimrReplicationSchemeEvents::TABLE_MOVED);
        const auto events = stand.WaitForEvents(TableName, NKikimrReplicationSchemeEvents::TABLE_TRUNCATED);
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

    Y_UNIT_TEST(ShouldDeliverAllObjectsAndNextChangeWhenLogOverflows) {
        // given
        TSchemeEventsStand stand;
        stand.SetMaxLogEntries(1);
        stand.ExecuteSchemeQuery(CreateIndexedTableQuery);
        stand.ExecuteSchemeQuery("CREATE VIEW report WITH (security_invoker = TRUE) AS SELECT 1");
        stand.SetMaxLogEntries(1000);

        // when
        stand.StartReplicationSource();
        const auto finished = stand.WaitForEvents(Database, NKikimrReplicationSchemeEvents::RESYNC_FINISHED);
        stand.ExecuteSchemeQuery("DROP VIEW report");

        // then
        const auto views = stand.WaitForEvents("report", NKikimrReplicationSchemeEvents::VIEW_DROPPED);
        UNIT_ASSERT(AnyOf(views, HasType(NKikimrReplicationSchemeEvents::VIEW_UPSERTED)));
        UNIT_ASSERT(finished.front().HasResyncStarted());
        const auto tables = stand.WaitForEvents(TableName, NKikimrReplicationSchemeEvents::INDEX_UPSERTED);
        UNIT_ASSERT_VALUES_EQUAL(tables.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(tables[0].GetTableUpserted().GetDefinition().ColumnsSize(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(tables[1].GetIndexUpserted().GetTable().GetId(), tables[0].GetEntity().GetId());
    }

    Y_UNIT_TEST(ShouldDeliverDefaultsTopicAndChangefeedWhenLogOverflows) {
        // given
        TSchemeEventsStand stand;
        stand.SetMaxLogEntries(1);
        stand.ExecuteSchemeQuery("CREATE TOPIC inbox (CONSUMER reader)");
        stand.ExecuteSchemeQuery("CREATE TABLE prices (id Uint64, price Int32 DEFAULT 5, PRIMARY KEY (id))");
        stand.ExecuteSchemeQuery("ALTER TABLE prices ADD CHANGEFEED changes WITH (MODE = 'UPDATES', FORMAT = 'JSON')");
        stand.SetMaxLogEntries(1000);

        // when
        stand.StartReplicationSource();
        stand.WaitForEvents(Database, NKikimrReplicationSchemeEvents::RESYNC_FINISHED);

        // then
        const auto topics = stand.WaitForEvents("inbox", NKikimrReplicationSchemeEvents::TOPIC_UPSERTED);
        UNIT_ASSERT_VALUES_EQUAL(topics.size(), 1u);
        const auto events = stand.WaitForEvents("prices", NKikimrReplicationSchemeEvents::CHANGEFEED_UPSERTED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 3u);
        UNIT_ASSERT(events[0].HasTableUpserted());
        UNIT_ASSERT_VALUES_EQUAL(events[1].GetColumnConstraintsChanged().GetChanges().GetColumns(0).GetName(), "price");
        UNIT_ASSERT_VALUES_EQUAL(events[2].GetChangefeedUpserted().GetTable().GetId(), events[0].GetEntity().GetId());
    }

    Y_UNIT_TEST(ShouldRestoreSchemaWhenSourceIsRestartedInMiddleOfResync) {
        // given
        TSchemeEventsStand stand;
        PrepareLostSchema(stand);
        stand.StartReplicationSource(NKikimrReplicationSchemeEvents::VIEW_UPSERTED);
        stand.WaitForEvents(TableName, NKikimrReplicationSchemeEvents::INDEX_UPSERTED);
        stand.WaitForEvents("/inbox", NKikimrReplicationSchemeEvents::TOPIC_UPSERTED);

        // when
        stand.StopReplicationSource();
        stand.ExecuteSchemeQuery("DROP TOPIC inbox");
        stand.ExecuteSchemeQuery("CREATE VIEW later WITH (security_invoker = TRUE) AS SELECT 2");
        stand.StartReplicationSource();
        stand.WaitForEvents(Database, NKikimrReplicationSchemeEvents::RESYNC_FINISHED);
        stand.ExecuteSchemeQuery("DROP VIEW report");

        // then
        const auto events = stand.WaitForEvents(Database, NKikimrReplicationSchemeEvents::VIEW_DROPPED);
        UNIT_ASSERT_VALUES_EQUAL(CountIf(events, HasType(NKikimrReplicationSchemeEvents::RESYNC_STARTED)), 2);
        UNIT_ASSERT_VALUES_EQUAL(CountIf(events, HasType(NKikimrReplicationSchemeEvents::RESYNC_FINISHED)), 1);
        const TReceivedSchema schema(events);
        UNIT_ASSERT(schema.Contains("/Root/orders"));
        UNIT_ASSERT(schema.Contains("/Root/orders/by_name"));
        UNIT_ASSERT(schema.Contains("/Root/later"));
        UNIT_ASSERT(!schema.Contains("/Root/inbox"));
        UNIT_ASSERT(!schema.Contains("/Root/report"));
    }

    Y_UNIT_TEST(ShouldRestoreSchemaWhenObjectsChangeDuringResync) {
        // given
        TSchemeEventsStand stand;
        PrepareLostSchema(stand);
        stand.StartReplicationSource(NKikimrReplicationSchemeEvents::VIEW_UPSERTED);
        stand.WaitForEvents(TableName, NKikimrReplicationSchemeEvents::INDEX_UPSERTED);
        stand.WaitForEvents("/inbox", NKikimrReplicationSchemeEvents::TOPIC_UPSERTED);

        // when
        stand.ExecuteSchemeQuery("ALTER TABLE orders RENAME TO archive");
        stand.ExecuteSchemeQuery("CREATE VIEW later WITH (security_invoker = TRUE) AS SELECT 2");
        stand.ExecuteSchemeQuery("DROP TOPIC inbox");
        stand.AcceptRefusedEvents();

        // then
        const auto events = stand.WaitForEvents(Database, NKikimrReplicationSchemeEvents::TOPIC_DROPPED);
        UNIT_ASSERT_VALUES_EQUAL(CountIf(events, HasType(NKikimrReplicationSchemeEvents::RESYNC_STARTED)), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountIf(events, HasType(NKikimrReplicationSchemeEvents::RESYNC_FINISHED)), 1);
        const TReceivedSchema schema(events);
        UNIT_ASSERT(schema.Contains("/Root/archive"));
        UNIT_ASSERT(schema.Contains("/Root/archive/by_name"));
        UNIT_ASSERT(schema.Contains("/Root/report"));
        UNIT_ASSERT(schema.Contains("/Root/later"));
        UNIT_ASSERT(!schema.Contains("/Root/orders"));
        UNIT_ASSERT(!schema.Contains("/Root/inbox"));
    }

    Y_UNIT_TEST(ShouldDeliverUsersGroupsAndGrants) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();
        stand.ExecuteSchemeQuery(CreateIndexedTableQuery);

        // when
        stand.ExecuteSchemeQuery("CREATE USER alice PASSWORD 'password'");
        stand.ExecuteSchemeQuery("CREATE GROUP readers WITH USER alice");
        stand.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/orders` TO readers");
        stand.ExecuteSchemeQuery("REVOKE 'ydb.generic.read' ON `/Root/orders` FROM readers");
        stand.ExecuteSchemeQuery("DROP USER alice");

        // then
        const auto users = stand.WaitForEvents("/alice", NKikimrReplicationSchemeEvents::USER_DROPPED);
        UNIT_ASSERT_VALUES_EQUAL(users.size(), 2u);
        UNIT_ASSERT(users[0].GetUserCreated().GetDefinition().GetCanLogin());
        const auto groups = stand.WaitForEvents("/readers", NKikimrReplicationSchemeEvents::GROUP_ALTERED);
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2u);
        UNIT_ASSERT(groups[0].HasGroupCreated());
        UNIT_ASSERT_VALUES_EQUAL(groups[1].GetGroupAltered().GetChanges().GetMember(), "alice");
        const auto tables = stand.WaitForEvents(TableName, NKikimrReplicationSchemeEvents::GRANTS_ALTERED, 2);
        UNIT_ASSERT_VALUES_EQUAL(tables.size(), 4u);
        const auto& granted = tables[2].GetGrantsAltered().GetChanges();
        UNIT_ASSERT_VALUES_EQUAL(granted.GetDiff().DiffACESize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(granted.GetAcl().ACESize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(granted.GetAcl().GetACE(0).GetSID(), "readers");
        UNIT_ASSERT_VALUES_EQUAL(tables[3].GetGrantsAltered().GetChanges().GetAcl().ACESize(), 0u);
    }

    Y_UNIT_TEST(ShouldDeliverUsersGroupsAndGrantsWhenLogOverflows) {
        // given
        TSchemeEventsStand stand;
        stand.SetMaxLogEntries(1);
        stand.ExecuteSchemeQuery(CreateIndexedTableQuery);
        stand.ExecuteSchemeQuery("CREATE USER alice PASSWORD 'password'");
        stand.ExecuteSchemeQuery("CREATE GROUP readers WITH USER alice");
        stand.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/orders` TO readers");
        stand.SetMaxLogEntries(1000);

        // when
        stand.StartReplicationSource();
        const auto events = stand.WaitForEvents(Database, NKikimrReplicationSchemeEvents::RESYNC_FINISHED);

        // then
        UNIT_ASSERT(AnyOf(events, HasType(NKikimrReplicationSchemeEvents::DATABASE_GRANTS_ALTERED)));
        UNIT_ASSERT(AnyOf(events, HasType(NKikimrReplicationSchemeEvents::DATABASE_OWNER_ALTERED)));
        const auto users = stand.WaitForEvents("/alice", NKikimrReplicationSchemeEvents::USER_UPSERTED);
        UNIT_ASSERT_VALUES_EQUAL(users.size(), 1u);
        const auto groups = stand.WaitForEvents("/readers", NKikimrReplicationSchemeEvents::GROUP_ALTERED);
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2u);
        UNIT_ASSERT(groups[0].HasGroupUpserted());
        UNIT_ASSERT_VALUES_EQUAL(groups[1].GetGroupAltered().GetChanges().GetMember(), "alice");
        const auto tables = stand.WaitForEvents(TableName, NKikimrReplicationSchemeEvents::INDEX_UPSERTED);
        UNIT_ASSERT_VALUES_EQUAL(tables.size(), 2u);
        const auto& permissions = tables[0].GetTableUpserted().GetPermissions();
        UNIT_ASSERT(!permissions.GetOwner().empty());
        UNIT_ASSERT_VALUES_EQUAL(permissions.GetAcl().ACESize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(permissions.GetAcl().GetACE(0).GetSID(), "readers");
    }

    Y_UNIT_TEST(ShouldForgetMemberOfGroupWhenItsRemovalIsLost) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();
        stand.ExecuteSchemeQuery("CREATE USER alice PASSWORD 'password'");
        stand.ExecuteSchemeQuery("CREATE GROUP readers WITH USER alice");
        const auto received = stand.WaitForEvents(AnyObject, NKikimrReplicationSchemeEvents::GROUP_ALTERED);
        stand.StopReplicationSource();
        stand.SetMaxLogEntries(1);
        stand.ExecuteSchemeQuery("ALTER GROUP readers DROP USER alice");
        stand.ExecuteSchemeQuery("CREATE VIEW report WITH (security_invoker = TRUE) AS SELECT 1");
        stand.ExecuteSchemeQuery("CREATE VIEW later WITH (security_invoker = TRUE) AS SELECT 2");
        stand.SetMaxLogEntries(1000);

        // when
        stand.StartReplicationSource();
        const auto events = stand.WaitForEvents(AnyObject, NKikimrReplicationSchemeEvents::RESYNC_FINISHED);

        // then
        UNIT_ASSERT(TReceivedSchema(received).HasMember("readers", "alice"));
        UNIT_ASSERT(!TReceivedSchema(events).HasMember("readers", "alice"));
        UNIT_ASSERT(TReceivedSchema(events).Contains("/Root/report"));
    }

    Y_UNIT_TEST(ShouldDeliverViewAndTopicEvents) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();

        // when
        stand.ExecuteSchemeQuery("CREATE VIEW report WITH (security_invoker = TRUE) AS SELECT 1");
        stand.ExecuteSchemeQuery("DROP VIEW report");
        stand.ExecuteSchemeQuery("CREATE TOPIC inbox (CONSUMER reader)");
        stand.ExecuteSchemeQuery("ALTER TOPIC inbox SET (retention_period = Interval('PT1H'))");
        stand.ExecuteSchemeQuery("DROP TOPIC inbox");

        // then
        const auto views = stand.WaitForEvents("report", NKikimrReplicationSchemeEvents::VIEW_DROPPED);
        UNIT_ASSERT_VALUES_EQUAL(views.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(views[0].GetViewCreated().GetDefinition().GetQueryText(), "SELECT 1");
        const auto topics = stand.WaitForEvents("inbox", NKikimrReplicationSchemeEvents::TOPIC_DROPPED);
        UNIT_ASSERT_VALUES_EQUAL(topics.size(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(topics[0].GetTopicCreated().GetDefinition().ConsumersSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(topics[1].GetTopicAltered().GetChanges().GetLifetimeSeconds(), 3600);
    }

    Y_UNIT_TEST(ShouldDeliverEventsWhenSchemeShardStartsSender) {
        // given
        TSchemeEventsStand stand;
        stand.LetSchemeShardStartSender();

        // when
        stand.ExecuteSchemeQuery("CREATE RESOURCE POOL pool27 WITH (CONCURRENT_QUERY_LIMIT = 5)");

        // then
        const auto events = stand.WaitForEvents(PoolName, NKikimrReplicationSchemeEvents::RESOURCE_POOL_CREATED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1u);
    }

    Y_UNIT_TEST(ShouldDeliverChangeWhenSchemeShardIsRestarted) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();
        stand.ExecuteSchemeQuery("CREATE RESOURCE POOL pool27 WITH (CONCURRENT_QUERY_LIMIT = 5)");
        stand.WaitForEvents(PoolName, NKikimrReplicationSchemeEvents::RESOURCE_POOL_CREATED);

        // when
        stand.RestartSchemeShard();
        stand.ExecuteSchemeQuery("ALTER RESOURCE POOL pool27 SET (CONCURRENT_QUERY_LIMIT = 2)");

        // then
        const auto events = stand.WaitForEvents(PoolName, NKikimrReplicationSchemeEvents::RESOURCE_POOL_ALTERED);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2u);
        UNIT_ASSERT_LT(events[0].GetEventId().GetSeqNo(), events[1].GetEventId().GetSeqNo());
    }
}

}
