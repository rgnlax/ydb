#include "private_events.h"
#include "public_events.h"
#include "scheme_object_event_dispatcher.h"
#include "scheme_object_event_handlers.h"
#include "target_table.h"

#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/protos/subdomains.pb.h>
#include <ydb/core/scheme_object_events/database.h>
#include <ydb/core/scheme_object_events/events.h>
#include <ydb/core/scheme_object_events/protos/events.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_replication.h>
#include <ydb/core/tx/replication/ut_helpers/test_table.h>
#include <ydb/core/tx/replication/ut_helpers/test_topic.h>
#include <ydb/core/tx/replication/ut_helpers/write_topic.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/ut_helpers/test_env.h>
#include <ydb/core/tx/sequenceshard/public/events.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/library/mkql_proto/protos/minikql.pb.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/digest/city.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/string/printf.h>

#include <atomic>
#include <memory>
#include <mutex>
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

NTestHelpers::TFeatureFlags MakeTopicCatalogFlags(bool native) {
    auto flags = MakeCatalogFlags();
    flags.FeatureFlags.SetEnableTopicReplication(true);
    flags.FeatureFlags.SetEnableTopicSchemaReplication(native);
    flags.FeatureFlags.SetEnableTopicDiskSubDomainQuota(true);
    return flags;
}

NTestHelpers::TFeatureFlags MakeStaticTopicFlags() {
    auto flags = MakeTopicCatalogFlags(true);
    flags.FeatureFlags.SetEnableAsyncReplicationSchemaSync(false);
    flags.FeatureFlags.SetEnableTopicSourceIdMappingById(false);
    return flags;
}

NKikimrSchemeObjectEvents::TEvent MakeTopicAlter(ui64 seqNo, const TString& topicPath,
        const NKikimrSchemeOp::TDirEntry& src, ui64 version)
{
    auto event = MakeEvent(seqNo, topicPath);
    auto& path = *event.MutableEntity()->MutablePath();
    path.SetPathType(NKikimrSchemeOp::EPathTypePersQueueGroup);
    path.SetCreateTxId(src.GetCreateTxId());
    path.MutablePathId()->SetLocalId(src.GetPathId());
    event.SetVersion(version);
    event.MutableTopicAltered()->MutableSettings()->SetLifetimeSeconds(10800);
    return event;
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

NKikimrSchemeOp::TModifyScheme BuildServiceOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const NKikimrSchemeOp::TPathDescription& dst = {})
{
    const auto* handler = FindSchemeObjectEventHandler(event.GetChangeCase());
    UNIT_ASSERT(handler);
    auto operation = handler->BuildOperation(event, "/Root/dst/object", dst);
    UNIT_ASSERT(std::holds_alternative<NKikimrSchemeOp::TModifyScheme>(operation));
    return std::get<NKikimrSchemeOp::TModifyScheme>(std::move(operation));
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

struct TSchemaChangeProbe {
    std::mutex Lock;
    NKikimrSchemeObjectEvents::TEvent Event;
    std::atomic<ui64> CompletedTx = 0;
};

struct TSchemeObjectEventsOptions {
    bool BootstrapFeed = false;
    bool IndependentTopicMirrors = false;
    bool ExactGlobalPair = false;
    bool DelayDestination = false;
    TMaybe<ui32> SourcePartitions = Nothing();
    Tests::TServerSettings::TAdditionalTablets AdditionalTablets = {};
    TString NestedJob = {};
};

TSchemeObjectEventsOptions WithFakeFileStore() {
    TSchemeObjectEventsOptions options;
    options.AdditionalTablets.emplace(TTabletTypes::FileStore,
        NSchemeShardUT_Private::TTestEnv::GetTabletCreationFunc(TTabletTypes::FileStore));
    return options;
}

NKikimrFileStore::TConfig MakeFileStoreConfig() {
    NKikimrFileStore::TConfig config;
    config.SetFileSystemId("fs");
    config.SetFolderId("folder");
    config.SetCloudId("cloud");
    config.SetBlockSize(4096);
    config.SetBlocksCount(4096);
    config.SetStorageMediaKind(1);
    for (ui32 i = 0; i < 4; ++i) {
        auto* profile = config.AddExplicitChannelProfiles();
        profile->SetPoolKind("test");
        profile->SetDataKind(i);
    }
    return config;
}

class TSchemeObjectEventsEnv {
public:
    explicit TSchemeObjectEventsEnv(const NTestHelpers::TFeatureFlags& flags, bool globalConsistency = false,
            TSchemeObjectEventsOptions options = {})
        : TSchemeObjectEventsEnv(flags, globalConsistency, NTestHelpers::ERuntimeMode::RealThreads, "table", std::move(options))
    {}

    TSchemeObjectEventsEnv(const NTestHelpers::TFeatureFlags& flags, bool globalConsistency,
            NTestHelpers::ERuntimeMode mode, const TString& tableName = "table",
            TSchemeObjectEventsOptions options = {})
        : Env(flags, true, mode, std::move(options.AdditionalTablets))
        , TableClient(Env.GetDriver())
        , QueryClient(Env.GetDriver())
        , TopicClient(Env.GetDriver())
    {
        auto& runtime = Env.GetRuntime();
        if (!runtime.IsRealThreads()) {
            runtime.SetFastSimulatedTime(false);
        }
        auto& defaults = runtime.GetAppData().ReplicationConfig;
        defaults.SetSchemaSyncPollIntervalSeconds(3600);
        defaults.SetEnableIndependentTopicMirrorsInGlobalCatalog(options.IndependentTopicMirrors);
        if (options.NestedJob) {
            defaults.SetInitialScan(false);
            auto& mapping = *defaults.AddNestedJobMappings();
            mapping.SetKind(NKikimrReplication::TReplicationDefaults::TNestedJobMapping::ASYNC_REPLICATION);
            mapping.SetSourceEndpoint(Env.GetEndpoint());
            mapping.SetSourcePath("/Root/src/" + options.NestedJob);
            mapping.SetDestinationPath("/Root/dst/" + options.NestedJob);
        }
        const auto service = runtime.Register(CreateReplicationService());
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), service);

        Env.RunCall([&] {
            Env.MkDir("/Root", ".metadata");
            UNIT_ASSERT_VALUES_EQUAL(Env.CreateTopic("/Root/.metadata", *NTestHelpers::MakeTopicDescription(
                NTestHelpers::TTestTopicDescription{.Name = "scheme_object_events"})), NMsgBusProxy::MSTATUS_OK);
            Env.MkDir("/Root", "src");
            if (options.DelayDestination) {
                Env.MkDir("/Root", "dst");
            }
            return true;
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
                .UniformPartitions = options.SourcePartitions,
            })), NMsgBusProxy::MSTATUS_OK);

        if (options.ExactGlobalPair) {
            runtime.GetAppData().ReplicationConfig.SetEnableExactGlobalSchemaVersions(true);
            ExecuteSchemeQuery("CREATE TABLE `/Root/src/other` (key Uint32, PRIMARY KEY (key));");
        }

        if (options.BootstrapFeed) {
            ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` ADD CHANGEFEED feed WITH (MODE='KEYS_ONLY', FORMAT='JSON');");
            ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` DROP CHANGEFEED feed;");
            ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` ADD CHANGEFEED feed WITH (MODE='UPDATES', FORMAT='JSON');");
        }

        auto endpoint = Env.GetEndpoint();
        const char* targets = "`/Root/src` AS `/Root/dst`";
        if (options.DelayDestination) {
            Env.RunCall([&] {
                ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u);)");
                return true;
            });
            DelayedDescribe = MakeHolder<TBlockEvents<TEvYdbProxy::TEvDescribeTableRequest>>(runtime,
                [&runtime](const auto& ev) {
                    return runtime.FindActor(ev->Sender)->GetActivityType()
                        == NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_CREATOR;
                });
            targets = "`/Root/src/table` AS `/Root/dst/table`";
        }
        if (flags.FeatureFlags.GetEnableTopicReplication()) {
            endpoint = "[::1]" + endpoint.substr(endpoint.rfind(':'));
            if (!flags.FeatureFlags.GetEnableAsyncReplicationSchemaSync()) {
                CreateSourceDir();
                ExecuteSchemeQuery("CREATE TOPIC `/Root/src/dir/topic`;");
                targets = "`/Root/src/dir/topic` AS `/Root/dst/topic`, `/Root/src/table` AS `/Root/dst/table`";
            }
        }
        ExecuteSchemeQuery(Sprintf(R"(
            CREATE ASYNC REPLICATION `/Root/replication` FOR %s
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin"%s%s);
        )", targets, endpoint.c_str(),
            options.NestedJob ? ", INITIAL_SCAN = TRUE" : "",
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

    auto& GetRuntime() {
        return Env.GetRuntime();
    }

    void ExpectReplicaRejection(const TString& query) {
        const auto result = RunSchemeQuery(query);
        UNIT_ASSERT(!result.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "async replica table");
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

    NYdb::NQuery::TExecuteQueryResult TryColumnQuery(const TString& query) {
        return Env.RunCall([&] {
            return QueryClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
    }

    NYdb::NQuery::TExecuteQueryResult ExecuteColumnQuery(const TString& query) {
        auto result = TryColumnQuery(query);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result;
    }

    static std::optional<ui64> ReadCount(const auto& result) {
        if (!result.IsSuccess()) {
            return std::nullopt;
        }
        NYdb::TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        return parser.ColumnParser("cnt").GetUint64();
    }

    std::optional<ui64> CountRows(const TString& table) {
        return ReadCount(TryExecuteDataQuery(Sprintf("SELECT COUNT(*) AS cnt FROM `%s`;", table.c_str())));
    }

    std::optional<ui64> CountColumnRows(const TString& table) {
        return ReadCount(TryColumnQuery(Sprintf("SELECT COUNT(*) AS cnt FROM `%s`;", table.c_str())));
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

    void WaitForEventsIssue(TStringBuf message) {
        WaitUntil([&] {
            const auto report = DescribeReplication();
            return AnyOf(report.GetTargets(), [&](const auto& target) {
                return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                    && TStringBuf(target.GetIssues(0).message()).Contains(message);
            });
        }, message);
    }

    NKikimrSchemeOp::TTableDescription DescribeReplicaTable(const TString& path = "/Root/dst/table") {
        return Env.GetDescription(path).GetPathDescription().GetTable();
    }

    ui64 SourceSchemaVersion() {
        return Env.GetDescription("/Root/src/table").GetPathDescription().GetTable().GetTableSchemaVersion();
    }

    void CreateSourceSequence() {
        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        const ui64 schemeShard = Env.GetSchemeshardId("/Root/src");
        constexpr ui64 txId = 987654321;
        auto create = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShard);
        auto& tx = *create->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateSequence);
        tx.SetWorkingDir("/Root/src");
        auto& sequence = *tx.MutableSequence();
        sequence.SetName("seq");
        sequence.SetDataType("Int64");
        sequence.SetStartValue(100);
        const auto result = Env.Send<TEvSchemeShard::TEvModifySchemeTransactionResult>(schemeShard, std::move(create));
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
            result->Get()->Record.ShortDebugString());
        Env.Send<TEvSchemeShard::TEvNotifyTxCompletionResult>(schemeShard, new TEvSchemeShard::TEvNotifyTxCompletion(txId));
    }

    void AddSequenceColumn(const TString& sequence) {
        using TAlterTableRpc = NGRpcService::TGrpcRequestOperationCall<Ydb::Table::AlterTableRequest,
            Ydb::Table::AlterTableResponse>;
        Ydb::Table::AlterTableRequest request;
        request.set_path("/Root/src/table");
        auto& column = *request.add_add_columns();
        column.set_name("counter");
        column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::INT64);
        column.mutable_from_sequence()->set_name(sequence);
        const auto result = NRpcService::DoLocalRpc<TAlterTableRpc>(
            std::move(request), "/Root", {}, Env.GetRuntime().GetActorSystem(0)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.operation().status(), Ydb::StatusIds::SUCCESS, result.operation().ShortDebugString());
    }

    std::optional<ui64> TableCheckpoint() {
        const auto table = Env.GetDescription("/Root/src/table").GetPathDescription().GetTable();
        if (table.CdcStreamsSize() != 1 || table.GetCdcStreams(0).GetState() != NKikimrSchemeOp::ECdcStreamStateReady) {
            return std::nullopt;
        }
        const TString path = TStringBuilder() << "/Root/src/table/" << table.GetCdcStreams(0).GetName();
        const auto topic = TopicClient.DescribeTopic(path, NYdb::NTopic::TDescribeTopicSettings().IncludeStats(true)).ExtractValueSync();
        UNIT_ASSERT_C(topic.IsSuccess(), topic.GetIssues().ToString());
        const auto& consumers = topic.GetTopicDescription().GetConsumers();
        if (consumers.empty()) {
            return std::nullopt;
        }
        const auto consumer = TopicClient.DescribeConsumer(path, consumers.front().GetConsumerName(),
            NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true)).ExtractValueSync();
        UNIT_ASSERT_C(consumer.IsSuccess(), consumer.GetIssues().ToString());
        ui64 total = 0;
        for (const auto& partition : topic.GetTopicDescription().GetPartitions()) {
            const auto* part = FindIfPtr(consumer.GetConsumerDescription().GetPartitions(), [&](const auto& candidate) {
                return candidate.GetPartitionId() == partition.GetPartitionId();
            });
            if (!part || !partition.GetPartitionStats() || !part->GetPartitionConsumerStats()
                || part->GetPartitionConsumerStats()->GetCommittedOffset() != partition.GetPartitionStats()->GetEndOffset())
            {
                return std::nullopt;
            }
            total += part->GetPartitionConsumerStats()->GetCommittedOffset();
        }
        return total;
    }

    void WaitForDelayedDestination() {
        WaitUntil([&] {
            const auto table = Env.GetDescription("/Root/src/table").GetPathDescription().GetTable();
            return !DelayedDescribe->empty() && table.CdcStreamsSize() == 1
                && table.GetCdcStreams(0).GetState() == NKikimrSchemeOp::ECdcStreamStateReady;
        }, "initial scan finished while destination DescribeTable is delayed");
    }

    void ResumeDestination() {
        DelayedDescribe->Stop().Unblock();
        WaitUntil([&] {
            return CountRows("/Root/dst/table") == 1u;
        }, "initial scan row with original key");
    }

    void ReplaceReplicationConsumer() {
        const auto table = Env.GetDescription("/Root/src/table").GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.CdcStreamsSize(), 1);
        const TString path = TStringBuilder() << "/Root/src/table/" << table.GetCdcStreams(0).GetName();
        const auto topic = TopicClient.DescribeTopic(path).ExtractValueSync();
        UNIT_ASSERT_C(topic.IsSuccess(), topic.GetIssues().ToString());
        const auto& consumers = topic.GetTopicDescription().GetConsumers();
        UNIT_ASSERT_VALUES_EQUAL(consumers.size(), 1u);
        const auto& name = consumers.front().GetConsumerName();
        NYdb::NTopic::TAlterTopicSettings confirm;
        confirm.BeginAlterConsumer(name).BeginAlterAttributes().Add("_ydb_replica_schema_ready_for",
            ToString(topic.GetTopicDescription().GetCreationTimestamp().TxId));
        const auto replay = TopicClient.AlterTopic(path, confirm).ExtractValueSync();
        UNIT_ASSERT_C(replay.IsSuccess(), replay.GetIssues().ToString());

        NYdb::NTopic::TAlterTopicSettings replace;
        replace.AppendDropConsumers(name);
        replace.BeginAddConsumer(name);
        const auto replaced = TopicClient.AlterTopic(path, replace).ExtractValueSync();
        UNIT_ASSERT_C(replaced.IsSuccess(), replaced.GetIssues().ToString());
        const auto stale = TopicClient.AlterTopic(path, confirm).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(stale.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED, stale.GetIssues().ToString());
    }

    bool ExtendSourceKey(const TVector<TString>& previous = {"key"}, const TVector<TString>& suffix = {"region", "suffix"}) {
        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        const auto schemeShard = Env.GetSchemeshardId("/Root/src");
        const auto txId = ++NextAlterTxId;
        auto alter = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShard);
        auto& tx = *alter->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        tx.SetWorkingDir("/Root/src");
        auto& table = *tx.MutableAlterTable();
        table.SetName("table");
        for (auto it = suffix.rbegin(); it != suffix.rend(); ++it) {
            auto* column = table.AddColumns();
            column->SetName(*it);
            column->SetType("Uint32");
        }
        for (const auto& name : previous) {
            table.AddKeyColumnNames(name);
        }
        for (const auto& name : suffix) {
            table.AddKeyColumnNames(name);
        }
        const auto result = Env.Send<TEvSchemeShard::TEvModifySchemeTransactionResult>(schemeShard, std::move(alter));
        if (result->Get()->Record.GetStatus() == NKikimrScheme::StatusPreconditionFailed) {
            return false;
        }
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
            result->Get()->Record.ShortDebugString());
        Env.Send<TEvSchemeShard::TEvNotifyTxCompletionResult>(schemeShard, new TEvSchemeShard::TEvNotifyTxCompletion(txId));
        return true;
    }

    bool HasIndex(const TString& name, NKikimrSchemeOp::EIndexType type) {
        const auto table = DescribeReplicaTable();
        return AnyOf(table.GetTableIndexes(), [&](const auto& index) {
            return index.GetName() == name && index.GetType() == type && index.GetState() == NKikimrSchemeOp::EIndexStateReady;
        });
    }

    bool AsyncIndexHasRow(const TString& name, const TString& value, ui32 key) {
        auto session = TableClient.CreateSession().ExtractValueSync();
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
        const auto result = session.GetSession().ExecuteDataQuery(
            Sprintf("SELECT key FROM `/Root/dst/table` VIEW %s WHERE value = '%s'u;", name.c_str(), value.c_str()),
            NYdb::NTable::TTxControl::BeginTx(NYdb::NTable::TTxSettings::StaleRO()).CommitTx()).ExtractValueSync();
        if (!result.IsSuccess() || result.GetResultSet(0).RowsCount() != 1) {
            return false;
        }
        NYdb::TResultSetParser parser(result.GetResultSet(0));
        return parser.TryNextRow() && parser.ColumnParser("key").GetOptionalUint32() == key;
    }

    bool Exists(const TString& path) {
        return Env.GetDescription(path).GetSchemeStatus() == NKikimrScheme::StatusSuccess;
    }

    bool FeedReady(const TString& path) {
        const auto result = Env.GetDescription(path);
        return result.GetSchemeStatus() == NKikimrScheme::StatusSuccess
            && result.GetPathDescription().GetCdcStreamDescription().GetState() == NKikimrSchemeOp::ECdcStreamStateReady;
    }

    bool FeedDisabled(const TString& path) {
        const auto result = Env.GetDescription(path);
        return result.GetSchemeStatus() == NKikimrScheme::StatusSuccess
            && result.GetPathDescription().GetCdcStreamDescription().GetState() == NKikimrSchemeOp::ECdcStreamStateDisabled;
    }

    void DisableFeed(const TString& parent, ui64 txId, bool wrongOwner = false) {
        using namespace NSchemeShard;
        const auto id = Env.GetSchemeshardId(parent);
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(txId, id);
        auto& tx = *request->Record.AddTransaction();
        tx.SetWorkingDir(parent);
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterCdcStream);
        tx.MutableAlterCdcStream()->SetTableName("table");
        tx.MutableAlterCdcStream()->SetStreamName("feed");
        tx.MutableAlterCdcStream()->MutableDisable();
        if (wrongOwner) {
            tx.SetInternal(true);
            Env.GetPathId("/Root/src/table").ToProto(tx.MutableExpectedReplicationOwnerPathId());
        }
        auto result = Env.Send<TEvSchemeShard::TEvModifySchemeTransactionResult>(id, std::move(request));
        const auto& record = result->Get()->Record;
        if (parent == "/Root/dst") {
            UNIT_ASSERT_UNEQUAL(record.GetStatus(), NKikimrScheme::StatusAccepted);
            UNIT_ASSERT_STRING_CONTAINS(record.GetReason(), "async replica table");
            return;
        }
        UNIT_ASSERT_VALUES_EQUAL_C(record.GetStatus(), NKikimrScheme::StatusAccepted, record.GetReason());
        Env.Send<TEvSchemeShard::TEvNotifyTxCompletionResult>(id, new TEvSchemeShard::TEvNotifyTxCompletion(txId));
    }

    std::optional<ui64> FeedOffset(const TString& path) {
        const auto result = TopicClient.DescribeTopic(path, NYdb::NTopic::TDescribeTopicSettings().IncludeStats(true))
            .ExtractValueSync();
        if (!result.IsSuccess()) {
            return std::nullopt;
        }
        ui64 offset = 0;
        for (const auto& partition : result.GetTopicDescription().GetPartitions()) {
            if (!partition.GetPartitionStats()) {
                return std::nullopt;
            }
            offset += partition.GetPartitionStats()->GetEndOffset();
        }
        return offset;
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

    NKikimrReplication::TReplicationConfig::TTargetSpecific::TTarget WaitForTableTarget(const TString& path) {
        NKikimrReplication::TReplicationConfig::TTargetSpecific::TTarget target;
        WaitUntil([&] {
            const auto report = DescribeReplication();
            for (const auto& item : report.GetTargets()) {
                if (item.GetSrcPath() == path && item.GetSrcStreamName()
                    && FeedReady(path + "/" + item.GetSrcStreamName()))
                {
                    target = item;
                    return true;
                }
            }
            return false;
        }, "ready replication changefeed");
        return target;
    }

    void RemoveSourceDir() {
        NYdb::NScheme::TSchemeClient client(Env.GetDriver());
        const auto result = client.RemoveDirectory("/Root/src/dir").ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    void ClearStreamTimestamp(const TString& srcPath) {
        const auto controller = Env.GetDescription("/Root/replication")
            .GetPathDescription().GetReplicationDescription().GetControllerId();
        const auto report = DescribeReplication();
        const auto& targets = report.GetTargets();
        const auto table = FindIf(targets, [&](const auto& target) {
            return target.GetSrcPath() == srcPath;
        });
        UNIT_ASSERT(table != targets.end());
        const ui64 tid = table->GetId();
        NTestHelpers::ReadControllerQuery(Env.GetRuntime(), controller, Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '1)) '('TargetId (Uint64 '%lu))))
            (return (AsList (UpdateRow 'SrcStreams key '('('CreateStep (Null)) '('CreateTxId (Null))))))
        ))", tid));
    }

    ui64 ReadStreamTxId(ui64 tid) {
        const auto controller = Env.GetDescription("/Root/replication")
            .GetPathDescription().GetReplicationDescription().GetControllerId();
        const auto result = NTestHelpers::ReadControllerQuery(Env.GetRuntime(), controller, Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '1)) '('TargetId (Uint64 '%lu))))
            (return (AsList (SetResult 'Stream (SelectRow 'SrcStreams key '('CreateTxId)))))
        ))", tid));
        return result.GetValue().GetStruct(0).GetOptional().GetOptional().GetStruct(0).GetOptional().GetUint64();
    }

    bool ReadDeferredAlter() {
        const auto controller = Env.GetDescription("/Root/replication")
            .GetPathDescription().GetReplicationDescription().GetControllerId();
        const auto result = NTestHelpers::ReadControllerQuery(Env.GetRuntime(), controller, R"((
            (let key '('('Id (Uint64 '1))))
            (return (AsList (SetResult 'Replication (SelectRow 'Replications key '('DeferredAlter)))))
        ))");
        return result.GetValue().GetStruct(0).GetOptional().GetOptional().GetStruct(0).GetOptional().GetBool();
    }

    std::pair<ui32, bool> ReadTableBarrier(ui64 tid) {
        const auto controller = Env.GetDescription("/Root/replication")
            .GetPathDescription().GetReplicationDescription().GetControllerId();
        const auto result = NTestHelpers::ReadControllerQuery(Env.GetRuntime(), controller, Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '1)) '('Id (Uint64 '%lu))))
            (return (AsList (SetResult 'Barrier (SelectRow 'Targets key '('ObjectEvent 'SchemaBarrierPhase)))))
        ))", tid));
        const auto& row = result.GetValue().GetStruct(0).GetOptional().GetOptional();
        return {row.GetStruct(1).GetOptional().GetUint32(), !row.GetStruct(0).GetOptional().GetBytes().empty()};
    }

    Ydb::StatusIds::StatusCode WriteWithExpectedTable(const TString& query, const NKikimrSchemeOp::TDirEntry& expected,
            ui64 version = 0)
    {
        auto& runtime = Env.GetRuntime();
        auto event = MakeHolder<NKqp::TEvKqp::TEvQueryRequest>();
        auto& request = *event->Record.MutableRequest();
        request.SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        request.SetType(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
        request.SetDatabase("/Root");
        request.SetQuery(query);
        request.MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
        request.MutableTxControl()->set_commit_tx(true);
        request.MutableExpectedTable()->MutableTableId()->SetOwnerId(expected.GetSchemeshardId());
        request.MutableExpectedTable()->MutableTableId()->SetTableId(expected.GetPathId());
        request.MutableExpectedTable()->SetSchemaVersion(version);
        const auto edge = runtime.AllocateEdgeActor();
        ActorIdToProto(edge, event->Record.MutableRequestActorId());
        runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(edge.NodeId()), edge, event.Release()));
        return runtime.GrabEdgeEvent<NKqp::TEvKqp::TEvQueryResponse>(edge)->Get()->Record.GetYdbStatus();
    }

    bool EventsHealthy() {
        const auto report = DescribeReplication();
        return report.GetState().HasStandBy() && AnyOf(report.GetTargets(), [](const auto& target) {
            return target.GetSrcPath() == EventsTopicPath && !target.IssuesSize();
        });
    }

    bool SourceStreamReady() {
        const auto report = DescribeReplication();
        for (const auto& target : report.GetTargets()) {
            if (target.GetSrcPath() == "/Root/src/table" && target.GetSrcStreamName()) {
                return FeedReady(target.GetSrcPath() + "/" + target.GetSrcStreamName());
            }
        }
        return false;
    }

    auto BlockSchemaChangeCompletion(const std::shared_ptr<TSchemaChangeProbe>& probe,
            NKikimrSchemeObjectEvents::TEvent::ChangeCase change)
    {
        return Env.GetRuntime().AddObserver([probe, change](IEventHandle::TPtr& ev) {
            if (ev->GetTypeRewrite() == TEvService::EvSchemeObjectEventReport) {
                NKikimrSchemeObjectEvents::TEvent event;
                if (event.ParseFromString(ev->Get<TEvService::TEvSchemeObjectEventReport>()->Record.GetEvent())
                    && event.GetChangeCase() == change)
                {
                    std::lock_guard guard(probe->Lock);
                    probe->Event = std::move(event);
                }
            } else if (ev->GetTypeRewrite() == TEvPrivate::EvSchemaChangeDstAlterResult && ev->HasEvent()) {
                const auto* result = dynamic_cast<TEvPrivate::TEvSchemaChangeDstAlterResult*>(ev->GetBase());
                if (result && result->IsSuccess() && result->DstAlterTxId && !result->WaitingForIndexEvent
                    && (change != NKikimrSchemeObjectEvents::TEvent::kIndexCreated || result->DstIndexPathId))
                {
                    probe->CompletedTx = result->DstAlterTxId;
                    ev.Reset();
                }
            }
        });
    }

    void ExpectTruncateRejected(const TString& path, TStringBuf reason) {
        auto session = TableClient.CreateSession().ExtractValueSync();
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
        const auto result = session.GetSession().ExecuteSchemeQuery(Sprintf("TRUNCATE TABLE `%s`;", path.c_str())).ExtractValueSync();
        UNIT_ASSERT(!result.IsSuccess());
        const TString issues = result.GetIssues().ToString();
        UNIT_ASSERT_C(issues.Contains(reason), issues);
    }

    auto HideStreamTimestamps() {
        return Env.GetRuntime().AddObserver([](IEventHandle::TPtr& ev) {
            if (ev->GetTypeRewrite() == TEvPrivate::EvCreateStreamResult && ev->HasEvent()) {
                if (auto* result = dynamic_cast<TEvPrivate::TEvCreateStreamResult*>(ev->GetBase())) {
                    result->CreatedAt = TRowVersion::Min();
                }
            }
        });
    }

    TString CreateReadingsTable() {
        WaitUntil([&] { return Exists("/Root/dst/table") && FindEventsConsumer().has_value(); }, "events consumer");
        ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/src/readings` (id Uint64 NOT NULL, PRIMARY KEY(id))
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        )");
        ExecuteColumnQuery("UPSERT INTO `/Root/src/readings` (id) VALUES (10ul);");
        const TString dst = "/Root/dst/readings";
        WaitUntil([&] { return CountColumnRows(dst) == 1; }, "first complete column snapshot");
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

    ui64 TopicVersion(const TString& path) {
        return Env.GetDescription(path).GetPathDescription().GetPersQueueGroup().GetAlterVersion();
    }

    void WaitForStaticMirror() {
        const auto src = DescribeSelf("/Root/src/dir/topic");
        WaitUntil([&] {
            const auto config = TopicConfig("/Root/dst/topic");
            const auto& sourceId = config.GetAfterReplicationConfig().GetSourcePathId();
            return Exists("/Root/dst/table") && config.HasReplicatedConfigVersion()
                && sourceId.GetOwnerId() == src.GetSchemeshardId() && sourceId.GetLocalId() == src.GetPathId();
        }, "static topic mirror with the source identity");
    }

    ui64 WaitForPendingTopicAlter(ui64 versionDelta, ui64 count = 1) {
        WaitForCatalog();
        ExecuteSchemeQuery("CREATE TOPIC `/Root/src/topic`;");
        WaitUntil([&] {
            return TopicConfig("/Root/dst/topic").HasReplicatedConfigVersion();
        }, "initial native topic configuration");
        WriteEvent(MakeGrantsAltered(1, "/Root/src", "ready@as"));
        WaitUntil([&] { return HasAce("/Root/dst", "ready@as"); }, "events before topic alter");

        const auto src = Env.GetDescription("/Root/src/topic").GetPathDescription();
        const auto version = src.GetPersQueueGroup().GetAlterVersion() + versionDelta;
        const auto before = DescribeReplication().GetSchemaSync().GetLastWalkTime().SerializeAsString();
        for (ui64 seqNo = 2; seqNo < count + 2; ++seqNo) {
            WriteEvent(MakeTopicAlter(seqNo, "/Root/src/topic", src.GetSelf(), version));
        }
        WriteEvent(MakeGrantsAltered(count + 2, "/Root/src", "marker@as"));
        WaitUntil([&] {
            UNIT_ASSERT(!HasAce("/Root/dst", "marker@as"));
            return before != DescribeReplication().GetSchemaSync().GetLastWalkTime().SerializeAsString();
        }, "catalog probe while waiting for the native topic version");
        UNIT_ASSERT(TopicConfig("/Root/dst/topic").GetReplicatedConfigVersion() < version);
        return version;
    }

    ui64 SolomonPartitionCount(const TString& path) {
        return Env.GetDescription(path).GetPathDescription().GetSolomonDescription().GetPartitionCount();
    }

    void ModifyFileStore(const TString& directory, NKikimrSchemeOp::EOperationType operation,
            const NKikimrFileStore::TConfig& config = {}, NKikimrScheme::EStatus expected = NKikimrScheme::StatusAccepted)
    {
        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        const auto schemeShard = Env.GetSchemeshardId(directory);
        const auto txId = ++NextTxId;
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShard);
        auto& tx = *request->Record.AddTransaction();
        tx.SetWorkingDir(directory);
        tx.SetOperationType(operation);
        if (operation == NKikimrSchemeOp::ESchemeOpDropFileStore) {
            tx.MutableDrop()->SetName("fs");
        } else {
            auto* store = operation == NKikimrSchemeOp::ESchemeOpCreateFileStore
                ? tx.MutableCreateFileStore() : tx.MutableAlterFileStore();
            store->SetName("fs");
            store->MutableConfig()->CopyFrom(config);
        }
        const auto result = Env.Send<TEvSchemeShard::TEvModifySchemeTransactionResult>(schemeShard, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), expected, result->Get()->Record.GetReason());
        if (expected == NKikimrScheme::StatusAccepted) {
            Env.Send<TEvSchemeShard::TEvNotifyTxCompletionResult>(schemeShard, new TEvSchemeShard::TEvNotifyTxCompletion(txId));
        }
    }

    NKikimrSchemeOp::TFileStoreDescription FileStore(const TString& directory) {
        const auto result = Env.GetDescription(directory + "/fs");
        const auto& path = result.GetPathDescription();
        if (result.GetSchemeStatus() != NKikimrScheme::StatusSuccess || !path.GetSelf().GetCreateFinished()
            || path.GetSelf().GetPathState() != NKikimrSchemeOp::EPathStateNoChanges)
        {
            return {};
        }
        return path.GetFileStoreDescription();
    }

    std::optional<ui32> ExternalThreshold(const TString& path) {
        const auto description = Env.GetDescription(path);
        for (const auto& family : description.GetPathDescription().GetTable().GetPartitionConfig().GetColumnFamilies()) {
            if (family.GetId() == 0 && family.GetStorageConfig().HasExternalThreshold()) {
                return family.GetStorageConfig().GetExternalThreshold();
            }
        }
        return std::nullopt;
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

    void WriteTopic(const TString& path, std::string_view data) {
        UNIT_ASSERT(Env.RunCall([&] {
            return NTestHelpers::WriteTopic(Env, path, data, NYdb::NTopic::ECodec::RAW);
        }));
    }

    void WriteEvent(const NKikimrSchemeObjectEvents::TEvent& event) {
        const TString data = event.SerializeAsString();
        WriteTopic(EventsTopicPath, std::string_view(data.data(), data.size()));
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
    NYdb::NQuery::TQueryClient QueryClient;
    NYdb::NTopic::TTopicClient TopicClient;
    ui64 NextTxId = 281474976716000;
    THolder<TBlockEvents<TEvYdbProxy::TEvDescribeTableRequest>> DelayedDescribe;
    ui64 NextAlterTxId = 987654321;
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
        UNIT_ASSERT(domain.GetTablesMetricsLevel() == change.GetTablesMetricsLevel());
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

    Y_UNIT_TEST(PrimaryKeyExtensionWaitsForInitialDestinationSchema) {
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        TSchemeObjectEventsEnv env(flags, false, NTestHelpers::ERuntimeMode::Simulated, "table", {.DelayDestination = true});
        env.WaitForDelayedDestination();
        UNIT_ASSERT(!env.ExtendSourceKey());
        env.ResumeDestination();
        WaitUntil([&] { return env.ExtendSourceKey(); }, "owned destination confirms the initial schema");
        WaitUntil([&] { return env.DescribeReplicaTable().KeyColumnNamesSize() == 3; }, "expanded replica key");
    }

    Y_UNIT_TEST(PrimaryKeyExtensionRequiresOwnedDestination) {
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(false);
        TSchemeObjectEventsEnv env(flags);
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "unowned replica");
        UNIT_ASSERT(!env.DescribeReplicaTable().GetReplicationConfig().HasOwnerPathId());
        UNIT_ASSERT(!env.ExtendSourceKey());
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (11u, "new"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 2u; }, "continued replication");
    }

    Y_UNIT_TEST(PrimaryKeyExtensionConfirmationDoesNotSurviveConsumerReplacement) {
        TSchemeObjectEventsEnv env(MakeCatalogFlags());
        env.WaitForCatalog();
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u && env.TableCheckpoint().value_or(0) > 0; },
            "initial consumer");
        env.ReplaceReplicationConsumer();
        UNIT_ASSERT(!env.ExtendSourceKey());
    }

    Y_UNIT_TEST(ExtendPrimaryKeyOnNonEmptyRowReplica) {
        TSchemeObjectEventsEnv env(MakeCatalogFlags(), false, {.SourcePartitions = 2});
        env.WaitForCatalog();
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u), (3000000000u, "keep"u);)");
        ui64 before = 0;
        WaitUntil([&] {
            before = env.TableCheckpoint().value_or(0);
            return before && env.CountRows("/Root/dst/table") == 2u;
        }, "committed rows on both source shards");
        WaitUntil([&] { return env.ExtendSourceKey(); }, "primary key extension enabled for this stream");
        env.ExecuteDataQuery(R"(INSERT INTO `/Root/src/table` (key, region, suffix, value)
            VALUES (10u, 3u, 7u, "one"u), (10u, 7u, 3u, "two"u);)");
        WaitUntil([&] {
            return env.CountRows("/Root/dst/table") == 4u && env.TableCheckpoint().value_or(0) > before;
        }, "checkpoint beyond the primary key barrier and subsequent inserts");
        const auto table = env.DescribeReplicaTable();
        UNIT_ASSERT_VALUES_EQUAL(table.KeyColumnNamesSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(table.GetKeyColumnNames(0), "key");
        UNIT_ASSERT_VALUES_EQUAL(table.GetKeyColumnNames(1), "region");
        UNIT_ASSERT_VALUES_EQUAL(table.GetKeyColumnNames(2), "suffix");
        const auto rows = env.ExecuteDataQuery(R"(
            SELECT key FROM `/Root/dst/table` WHERE
                (key = 10u AND region IS NULL AND suffix IS NULL AND value = "old"u) OR
                (key = 3000000000u AND region IS NULL AND suffix IS NULL AND value = "keep"u) OR
                (key = 10u AND region = 3u AND suffix = 7u AND value = "one"u) OR
                (key = 10u AND region = 7u AND suffix = 3u AND value = "two"u);
        )");
        UNIT_ASSERT_VALUES_EQUAL(rows.GetResultSet(0).RowsCount(), 4);
        env.RebootController();
        env.ExecuteDataQuery(R"(DELETE FROM `/Root/src/table` WHERE key = 10u AND region IS NULL AND suffix IS NULL;)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 3u; }, "delete only the old null-suffix key");
        const auto retained = env.ExecuteDataQuery(R"(SELECT key FROM `/Root/dst/table` WHERE key = 10u AND region IS NOT NULL;)");
        UNIT_ASSERT_VALUES_EQUAL(retained.GetResultSet(0).RowsCount(), 2);
    }

    Y_UNIT_TEST(ExtendKeyTwiceAroundColumnConstraints) {
        // given
        auto flags = MakeCatalogFlags();
        flags.FeatureFlags.SetEnableAsyncReplicationColumnConstraints(true);
        TSchemeObjectEventsEnv env(flags, false, {.SourcePartitions = 2});
        env.WaitForCatalog();
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u), (3000000000u, "keep"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 2u; }, "original keys");
        WaitUntil([&] { return env.ExtendSourceKey({"key"}, {"new_key"}); }, "first key extension");
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ALTER COLUMN value SET DEFAULT "first"u;)");
        env.ExecuteDataQuery(R"(INSERT INTO `/Root/src/table` (key, new_key) VALUES (10u, 1u);)");
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ALTER COLUMN value SET NOT NULL;)");
        WaitUntil([&] {
            const auto table = env.DescribeReplicaTable();
            return table.KeyColumnNamesSize() == 2 && AnyOf(table.GetColumns(), [](const auto& column) {
                return column.GetName() == "value" && column.GetNotNull() && column.HasDefaultFromLiteral();
            }) && env.CountRows("/Root/dst/table") == 3u;
        }, "default and validated non-null value");
        env.RestartSchemeShardAndController();

        // when
        WaitUntil([&] { return env.ExtendSourceKey({"key", "new_key"}, {"region", "suffix"}); }, "second key extension");
        env.ExecuteDataQuery(R"(INSERT INTO `/Root/src/table` (key, new_key, region, suffix, value)
            VALUES (10u, 1u, 3u, 7u, "one"u), (10u, 1u, 7u, 3u, "two"u);)");
        env.ExecuteDataQuery(R"(DELETE FROM `/Root/src/table`
            WHERE key = 10u AND new_key IS NULL AND region IS NULL AND suffix IS NULL;)");
        env.ExecuteDataQuery(R"(UPDATE `/Root/src/table` SET value = "updated"u
            WHERE key = 10u AND new_key = 1u AND region = 7u AND suffix = 3u;)");
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ALTER COLUMN value DROP NOT NULL;)");
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ALTER COLUMN value DROP DEFAULT;)");
        env.ExecuteDataQuery(R"(INSERT INTO `/Root/src/table` (key, new_key, region, suffix) VALUES (20u, 1u, 2u, 3u);)");

        // then
        WaitUntil([&] {
            const auto table = env.DescribeReplicaTable();
            return table.KeyColumnNamesSize() == 4 && AnyOf(table.GetColumns(), [](const auto& column) {
                return column.GetName() == "value" && !column.GetNotNull() && !column.HasDefaultFromLiteral();
            }) && env.CountRows("/Root/dst/table") == 5u;
        }, "all four key components and restored nullability");
        const auto rows = env.ExecuteDataQuery(R"(
            SELECT key FROM `/Root/dst/table` WHERE
                (key = 3000000000u AND new_key IS NULL AND region IS NULL AND suffix IS NULL AND value = "keep"u) OR
                (key = 10u AND new_key = 1u AND region IS NULL AND suffix IS NULL AND value = "first"u) OR
                (key = 10u AND new_key = 1u AND region = 3u AND suffix = 7u AND value = "one"u) OR
                (key = 10u AND new_key = 1u AND region = 7u AND suffix = 3u AND value = "updated"u) OR
                (key = 20u AND new_key = 1u AND region = 2u AND suffix = 3u AND value IS NULL);
        )");
        UNIT_ASSERT_VALUES_EQUAL(rows.GetResultSet(0).RowsCount(), 5);
    }

    Y_UNIT_TEST(GlobalCatalogReplicatesNonEmptyLateTableAndLaterTransactions) {
        TSchemeObjectEventsEnv env(MakeCatalogFlags(), true);
        env.WaitForCatalog();
        env.CreateSourceDir();
        WaitUntil([&] { return env.Exists("/Root/dst/dir"); }, "directory");
        env.ExecuteSchemeQuery("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        WaitUntil([&] { return env.DescribeReplication().GetState().HasPaused(); }, "paused");

        env.ExecuteSchemeQuery("CREATE TABLE `/Root/src/dir/late` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/dir/late` (key, value) VALUES (10u, "old"u);)");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/dir/late` TO `marker@as`;");
        env.ExecuteSchemeQuery("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');");
        WaitUntil([&] { return env.CountRows("/Root/dst/dir/late") == 1u; }, "late initial scan");
        WaitUntil([&] { return env.HasAce("/Root/dst/dir/late", "marker@as"); }, "grant after table join");

        env.RebootController();
        env.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/src/table` (key, value) VALUES (1u, "anchor"u);
            UPSERT INTO `/Root/src/dir/late` (key, value) VALUES (20u, "new"u);
        )");
        WaitUntil([&] {
            const auto result = env.ExecuteDataQuery(R"(
                SELECT key, value FROM `/Root/dst/dir/late` ORDER BY key;
                SELECT key FROM `/Root/dst/table`;
            )");
            const auto count = result.GetResultSet(0).RowsCount();
            UNIT_ASSERT_VALUES_EQUAL(count, result.GetResultSet(1).RowsCount() + 1);
            if (count != 2) {
                return false;
            }
            NYdb::TResultSetParser rows(result.GetResultSet(0));
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("value").GetOptionalUtf8().value(), "old");
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("value").GetOptionalUtf8().value(), "new");
            return true;
        }, "atomic write to the original and new table");
        const auto report = env.DescribeReplication();
        UNIT_ASSERT_VALUES_EQUAL_C(report.TargetsSize(), 3, report.ShortDebugString());
        UNIT_ASSERT(report.GetState().HasStandBy());
        UNIT_ASSERT(report.GetConsistencySettings().HasGlobal());
    }

    Y_UNIT_TEST_TWIN(ChangefeedCreatedAndReplacedBeforeReplication, Global) {
        // given
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(true);
        TSchemeObjectEventsEnv env(flags, Global, {.BootstrapFeed = true});
        const TString path = "/Root/dst/table/feed";

        // when
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `bootstrapped@as`;");
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "bootstrapped@as"); }, "event after historical feeds");
        UNIT_ASSERT(env.FeedReady(path));
        const auto replica = env.DescribeReplicaTable();
        UNIT_ASSERT_VALUES_EQUAL(replica.CdcStreamsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(replica.GetCdcStreams(0).GetMode(), NKikimrSchemeOp::ECdcStreamModeUpdate);
        env.RebootController();
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, 'new'u);");

        // then
        WaitUntil([&] { return env.FeedOffset(path) == 1u; }, "writes after historical feed");
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` DROP CHANGEFEED feed;");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `removed@as`;");
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "removed@as"); }, "event after live drop");
        UNIT_ASSERT(!env.Exists(path));
    }

    Y_UNIT_TEST_TWIN(ExactGlobalChangefeedSpansTwoNonEmptyTables, InitialScan) {
        auto flags = MakeCatalogFlags();
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(true);
        flags.FeatureFlags.SetEnableChangefeedInitialScan(true);
        TSchemeObjectEventsEnv env(flags, true, {.ExactGlobalPair = true});
        env.WaitForCatalog();
        UNIT_ASSERT(env.DescribeReplication().GetConsistencySettings().GetGlobal().GetExactSchemaVersions());
        env.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/src/table` (key) VALUES (10u);
            UPSERT INTO `/Root/src/other` (key) VALUES (10u);
        )");
        WaitUntil([&] {
            return env.CountRows("/Root/dst/table") == 1u && env.CountRows("/Root/dst/other") == 1u;
        }, "first transaction in both tables");

        env.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/src/table` (key) VALUES (11u);
            UPSERT INTO `/Root/src/other` (key) VALUES (11u);
        )");
        env.ExecuteSchemeQuery(Sprintf("ALTER TABLE `/Root/src/table` ADD CHANGEFEED feed "
            "WITH (MODE='KEYS_ONLY', FORMAT='JSON', INITIAL_SCAN=%s);", InitialScan ? "TRUE" : "FALSE"));
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/other` (key) VALUES (12u);");
        env.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/src/table` (key) VALUES (20u);
            UPSERT INTO `/Root/src/other` (key) VALUES (20u);
        )");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `aftercut@as`;");
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "aftercut@as"); }, "event following ADD CHANGEFEED");
        const TString path = "/Root/dst/table/feed";
        UNIT_ASSERT(env.FeedReady(path));
        const ui64 expected = InitialScan ? 3 : 1;
        WaitUntil([&] {
            return env.FeedOffset(path) == expected && env.CountRows("/Root/dst/table") == 3u
                && env.CountRows("/Root/dst/other") == 4u;
        }, "initial and subsequent rows across the schema barrier");

        env.RebootController();
        env.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/src/table` (key) VALUES (30u);
            UPSERT INTO `/Root/src/other` (key) VALUES (30u);
        )");
        WaitUntil([&] {
            return env.FeedOffset(path) == expected + 1 && env.CountRows("/Root/dst/table") == 4u
                && env.CountRows("/Root/dst/other") == 5u;
        }, "committed rows after recovery without duplicate feed records");
        UNIT_ASSERT(env.DescribeReplication().GetState().HasStandBy());
    }

    Y_UNIT_TEST_TWIN(GlobalChangefeedOrdersWritesAndRejectsDirectChanges, InitialScan) {
        // given
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(true);
        flags.FeatureFlags.SetEnableChangefeedInitialScan(true);
        flags.FeatureFlags.SetEnableCdcKeyRangePartitioning(true);
        TSchemeObjectEventsEnv env(flags, true);
        WaitUntil([&] {
            return env.Exists("/Root/dst/table") && env.FindEventsConsumer().has_value();
        }, "global table and scheme events");
        env.ExpectReplicaRejection("ALTER TABLE `/Root/dst/table` ADD CHANGEFEED direct WITH (MODE='KEYS_ONLY', FORMAT='JSON');");
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/table` (key) VALUES (10u);");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "committed initial data");

        // when
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/table` (key) VALUES (11u);");
        env.ExecuteSchemeQuery(Sprintf("ALTER TABLE `/Root/src/table` ADD CHANGEFEED feed "
            "WITH (MODE='KEYS_ONLY', FORMAT='JSON', INITIAL_SCAN=%s);", InitialScan ? "TRUE" : "FALSE"));
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/table` (key) VALUES (20u);");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `created@as`;");
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "created@as"); }, "event after feed creation");
        const TString path = "/Root/dst/table/feed";
        UNIT_ASSERT(env.FeedReady(path));
        const ui64 expected = InitialScan ? 3 : 1;
        WaitUntil([&] { return env.FeedOffset(path) == expected; }, "committed changefeed records");
        env.RebootController();
        env.DisableFeed("/Root/dst", 210101);
        env.DisableFeed("/Root/dst", 210102, true);
        UNIT_ASSERT(env.FeedReady(path));
        env.DisableFeed("/Root/src", 210103);
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/table` (key) VALUES (30u);");

        // then
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 4u; }, "write after disable");
        UNIT_ASSERT(env.FeedDisabled(path));
        UNIT_ASSERT(env.FeedOffset(path) == expected);
        env.ExpectReplicaRejection("ALTER TABLE `/Root/dst/table` DROP CHANGEFEED feed;");
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` DROP CHANGEFEED feed;");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `dropped@as`;");
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "dropped@as"); }, "event after feed removal");
        UNIT_ASSERT(!env.Exists(path));
        UNIT_ASSERT(env.DescribeReplication().GetState().HasStandBy());
    }

    Y_UNIT_TEST_TWIN(AlterStoreExternalBlobsPreservesRows, GlobalConsistency) {
        // given
        auto flags = MakeCatalogFlags();
        flags.FeatureFlags.SetEnablePublicApiExternalBlobs(true);
        TSchemeObjectEventsEnv env(flags, GlobalConsistency);
        env.WaitForCatalog();
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (1u, "before"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "initial row");

        // when
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` SET (STORE_EXTERNAL_BLOBS = ENABLED);");
        UNIT_ASSERT(env.ExternalThreshold("/Root/src/table") == 512u * 1024);
        WaitUntil([&] { return env.ExternalThreshold("/Root/dst/table") == 512u * 1024; }, "external blobs enabled");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (2u, "during"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 2u; }, "row with external blobs enabled");
        env.RebootController();
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` SET (STORE_EXTERNAL_BLOBS = DISABLED);");
        UNIT_ASSERT(env.ExternalThreshold("/Root/src/table") == 0u);
        WaitUntil([&] { return env.ExternalThreshold("/Root/dst/table") == 0u; }, "explicitly disabled external blobs");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (3u, "after"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 3u; }, "row after disabling external blobs");

        // then
        const auto result = env.ExecuteDataQuery("SELECT value FROM `/Root/dst/table` ORDER BY key;");
        NYdb::TResultSetParser rows(result.GetResultSet(0));
        for (const auto* expected : {"before", "during", "after"}) {
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("value").GetOptionalUtf8().value(), expected);
        }
        UNIT_ASSERT(!rows.TryNextRow());
        UNIT_ASSERT(env.DescribeReplication().GetState().HasStandBy());
    }

    Y_UNIT_TEST(MoveActiveTableReplacesTargetAndReplaysAcrossRestart) {
        // given
        TSchemeObjectEventsEnv env(MakeCatalogFlags());
        env.WaitForCatalog();
        const auto oldTarget = env.WaitForTableTarget("/Root/src/table");
        const auto oldSrc = env.DescribeSelf("/Root/src/table");
        env.CreateSourceDir();
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (1u, "old"u), (2u, "gone"u);)");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `reader@as`;");
        WaitUntil([&] {
            return env.CountRows("/Root/dst/table") == 2u && env.HasAce("/Root/dst/table", "reader@as")
                && env.Exists("/Root/dst/dir");
        }, "original rows and grant");

        // when
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` RENAME TO `/Root/src/dir/moved`;");
        env.ExecuteDataQuery(R"(
            DELETE FROM `/Root/src/dir/moved` WHERE key = 2u;
            UPSERT INTO `/Root/src/dir/moved` (key, value) VALUES (1u, "changed"u), (3u, "new"u);
        )");
        env.RebootController();
        WaitUntil([&] {
            return !env.Exists("/Root/dst/table") && env.CountRows("/Root/dst/dir/moved") == 2u
                && env.HasAce("/Root/dst/dir/moved", "reader@as");
        }, "old target retired, new rows and grant");
        const auto moved = env.WaitForTableTarget("/Root/src/dir/moved");
        UNIT_ASSERT_UNEQUAL(moved.GetId(), oldTarget.GetId());
        UNIT_ASSERT_UNEQUAL(moved.GetSrcStreamName(), oldTarget.GetSrcStreamName());
        UNIT_ASSERT_VALUES_EQUAL(moved.GetDstPath(), "/Root/dst/dir/moved");
        UNIT_ASSERT(!env.Exists("/Root/src/dir/moved/" + oldTarget.GetSrcStreamName()));
        const auto newSrc = env.DescribeSelf("/Root/src/dir/moved");
        UNIT_ASSERT_UNEQUAL(oldSrc.GetCreateTxId(), newSrc.GetCreateTxId());
        const auto newDst = env.DescribeSelf("/Root/dst/dir/moved");

        env.ExecuteSchemeQuery("CREATE TABLE `/Root/src/table` (key Uint32, PRIMARY KEY (key));");
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/table` (key) VALUES (100u);");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "reused old name");
        const auto replacement = env.DescribeSelf("/Root/dst/table");
        auto drop = MakeEvent(1, "/Root/src/table");
        auto create = MakeEvent(2, "/Root/src/dir/moved");
        const auto identify = [](auto& event, const auto& src) {
            auto& path = *event.MutableEntity()->MutablePath();
            path.SetPathType(NKikimrSchemeOp::EPathTypeTable);
            path.SetCreateTxId(src.GetCreateTxId());
            path.MutablePathId()->SetLocalId(src.GetPathId());
        };
        identify(drop, oldSrc);
        identify(create, newSrc);
        drop.MutableTableDropped();
        create.MutableTableCreated();
        env.WriteEvent(drop);
        env.WriteEvent(create);
        env.WriteEvent(MakeGrantsAltered(3, "/Root/src", "first@as"));
        WaitUntil([&] { return env.HasAce("/Root/dst", "first@as"); }, "old-generation drop and create");
        env.RebootController();
        env.WriteEvent(drop);
        env.WriteEvent(create);
        env.WriteEvent(MakeGrantsAltered(4, "/Root/src", "second@as"));
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/dir/moved` (key, value) VALUES (4u, "live"u);)");

        // then
        WaitUntil([&] {
            return env.HasAce("/Root/dst", "second@as") && env.CountRows("/Root/dst/dir/moved") == 3u;
        }, "duplicate events and later writes");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf("/Root/dst/dir/moved").GetPathId(), newDst.GetPathId());
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf("/Root/dst/table").GetPathId(), replacement.GetPathId());
        UNIT_ASSERT_VALUES_EQUAL(env.WaitForTableTarget("/Root/src/dir/moved").GetId(), moved.GetId());
        const auto result = env.ExecuteDataQuery("SELECT key, value FROM `/Root/dst/dir/moved` ORDER BY key;");
        NYdb::TResultSetParser rows(result.GetResultSet(0));
        for (const auto& [key, value] : TVector<std::pair<ui32, TString>>{{1, "changed"}, {3, "new"}, {4, "live"}}) {
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("key").GetOptionalUint32().value(), key);
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("value").GetOptionalUtf8().value(), value);
        }
        const auto report = env.DescribeReplication();
        UNIT_ASSERT_VALUES_EQUAL_C(report.TargetsSize(), 3, report.ShortDebugString());
        UNIT_ASSERT(report.GetState().HasStandBy());
    }

    Y_UNIT_TEST_TWIN(MoveTableWaitsForOccupiedDestinationAndPreservesReplacementFeed, DropReplication) {
        // given
        TSchemeObjectEventsEnv env(MakeCatalogFlags());
        env.WaitForCatalog();
        const auto original = env.WaitForTableTarget("/Root/src/table");
        TString unchanged;
        if (DropReplication) {
            env.ExecuteSchemeQuery("CREATE TABLE `/Root/src/other` (key Uint32, PRIMARY KEY (key));");
            unchanged = "/Root/src/other/" + env.WaitForTableTarget("/Root/src/other").GetSrcStreamName();
        }
        env.CreateSourceDir();
        WaitUntil([&] { return env.Exists("/Root/dst/dir"); }, "new directory");
        env.ExecuteSchemeQuery("CREATE TABLE `/Root/dst/dir/moved` (key Uint32, PRIMARY KEY (key));");
        env.ExecuteDataQuery("UPSERT INTO `/Root/dst/dir/moved` (key) VALUES (99u);");
        const auto local = env.DescribeSelf("/Root/dst/dir/moved");
        env.ExecuteSchemeQuery("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        WaitUntil([&] { return env.DescribeReplication().GetState().HasPaused(); }, "paused");

        // when
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/table` (key) VALUES (1u);");
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` RENAME TO `/Root/src/dir/moved`;");
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/dir/moved` (key) VALUES (2u);");
        env.ExecuteSchemeQuery("CREATE TABLE `/Root/src/table` (key Uint32, PRIMARY KEY (key));");
        env.ExecuteSchemeQuery(Sprintf("ALTER TABLE `/Root/src/table` ADD CHANGEFEED `%s` "
            "WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON');", original.GetSrcStreamName().c_str()));
        if (DropReplication) {
            env.RebootController();
            env.ExecuteSchemeQuery("DROP ASYNC REPLICATION `/Root/replication`;");
            UNIT_ASSERT(!env.Exists(unchanged));
            UNIT_ASSERT(env.FeedReady("/Root/src/table/" + original.GetSrcStreamName()));
            return;
        }
        env.ExecuteSchemeQuery("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');");
        WaitUntil([&] {
            const auto report = env.DescribeReplication();
            return AnyOf(report.GetSchemaSync().GetObjects(), [](const auto& item) {
                return item.GetSrcPath() == "/Root/src/dir/moved" && !item.HasTargetId()
                    && item.GetState() == NKikimrReplication::TSchemaSyncState::OBJECT_STATE_BLOCKED;
            });
        }, "conflict with local table");

        // then
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf("/Root/dst/dir/moved").GetPathId(), local.GetPathId());
        UNIT_ASSERT(env.CountRows("/Root/dst/dir/moved") == 1u);
        env.ExecuteSchemeQuery("DROP TABLE `/Root/dst/dir/moved`;");
        env.RebootController();
        WaitUntil([&] { return env.CountRows("/Root/dst/dir/moved") == 2u; }, "fresh snapshot after conflict");
        const auto replacement = env.WaitForTableTarget("/Root/src/table");
        UNIT_ASSERT_UNEQUAL(replacement.GetId(), original.GetId());
        UNIT_ASSERT(env.FeedReady("/Root/src/table/" + original.GetSrcStreamName()));
    }

    Y_UNIT_TEST_TWIN(RecheckChangefeedGenerationBeforeStartingWorkers, PermanentMismatch) {
        TSchemeObjectEventsEnv env(MakeCatalogFlags());
        env.WaitForCatalog();
        const auto target = env.WaitForTableTarget("/Root/src/table");
        const auto feedTxId = env.DescribeSelf("/Root/src/table/" + target.GetSrcStreamName()).GetCreateTxId();
        UNIT_ASSERT(feedTxId);
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/table` (key) VALUES (9u);");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "worker before pause");
        env.ExecuteSchemeQuery("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
        WaitUntil([&] { return env.DescribeReplication().GetState().HasPaused(); }, "paused");
        env.RebootController();

        // Simulate the old feed name resolving to a replacement before the first
        // catalog walk has reported the MOVE. No partition may be registered.
        auto replaced = std::make_shared<std::atomic<bool>>(false);
        auto checks = std::make_shared<std::atomic<ui32>>(0);
        auto started = std::make_shared<std::atomic<bool>>(false);
        {
            auto observer = env.GetRuntime().AddObserver([=, tid = target.GetId()](IEventHandle::TPtr& ev) {
                if (ev->GetTypeRewrite() == TEvYdbProxy::EvDescribeTopicResponse) {
                    const auto& result = ev->Get<TEvYdbProxy::TEvDescribeTopicResponse>()->Result;
                    if (result.IsSuccess() && result.GetTopicDescription().GetCreationTimestamp().TxId == feedTxId) {
                        auto proto = NYdb::TProtoAccessor::GetProto(result.GetTopicDescription());
                        proto.mutable_self()->mutable_created_at()->set_tx_id(feedTxId + 1);
                        ev.Reset(new IEventHandle(ev->GetRecipientRewrite(), ev->Sender,
                            new TEvYdbProxy::TEvDescribeTopicResponse(NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), std::move(proto)),
                            0, ev->Cookie));
                        *replaced = true;
                    }
                } else if (ev->GetTypeRewrite() == TEvService::TEvRunWorker::EventType) {
                    if (TWorkerId::Parse(ev->Get<TEvService::TEvRunWorker>()->Record.GetWorker()).TargetId() == tid) {
                        *started = true;
                    }
                } else if (ev->GetTypeRewrite() == TEvPrivate::EvRunSchemaSyncRound && ev->HasEvent()) {
                    const auto* round = dynamic_cast<TEvPrivate::TEvRunSchemaSyncRound*>(ev->GetBase());
                    if (round && round->Request && round->StreamTargetId == tid && replaced->load()) {
                        ++*checks;
                    }
                }
            });
            env.ExecuteSchemeQuery("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');");
            WaitUntil([&] { return checks->load() || started->load(); }, "registration checks feed generation");
            UNIT_ASSERT(checks->load());
            UNIT_ASSERT(!started->load());
            if (PermanentMismatch) {
                WaitUntil([&] { return env.DescribeReplication().GetState().HasError(); }, "confirmed feed replacement");
                UNIT_ASSERT(checks->load() >= 2);
                UNIT_ASSERT(!started->load());
                UNIT_ASSERT_STRING_CONTAINS(env.DescribeReplication().ShortDebugString(), "changefeed missing or replaced");
                env.RebootController();
                UNIT_ASSERT(env.DescribeReplication().GetState().HasError());
                UNIT_ASSERT(env.CountRows("/Root/dst/table") == 1u);
                return;
            }
        }
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/table` (key) VALUES (10u);");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 2u; }, "worker retry on the original feed");
        env.ClearStreamTimestamp("/Root/src/table");
        env.RebootController();
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/table` (key) VALUES (11u);");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 3u; }, "recover a legacy stream timestamp");
        UNIT_ASSERT_VALUES_EQUAL(target.GetId(), env.WaitForTableTarget("/Root/src/table").GetId());
    }

    Y_UNIT_TEST(MoveTableRejectsGlobalAndOutOfScopeWithoutStoppingReplication) {
        for (const bool global : {false, true}) {
            TSchemeObjectEventsEnv env(MakeCatalogFlags(), global);
            env.WaitForCatalog();
            const auto target = env.WaitForTableTarget("/Root/src/table");
            const auto status = env.RunSchemeQuery(global
                ? "ALTER TABLE `/Root/src/table` RENAME TO `/Root/src/moved`;"
                : "ALTER TABLE `/Root/src/table` RENAME TO `/Root/unmapped`;");
            UNIT_ASSERT(!status.IsSuccess());
            UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(), "Cannot move table with cdc streams");
            UNIT_ASSERT(env.FeedReady("/Root/src/table/" + target.GetSrcStreamName()));
            env.ExecuteDataQuery("UPSERT INTO `/Root/src/table` (key) VALUES (7u);");
            WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "replication after rejected rename");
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

    Y_UNIT_TEST(TruncateReleasesPostBarrierWritesOnceAfterRestart) {
        // given
        TSchemeObjectEventsEnv env(MakeCatalogFlags());
        env.WaitForCatalog();
        const auto initial = env.WaitForTableTarget("/Root/src/table");
        const TString dst = "/Root/dst/table";
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (1u, "old"u), (2u, "removed"u);)");
        WaitUntil([&] { return env.CountRows(dst) == 2; }, "pre-truncate rows");
        const auto pathId = env.DescribeSelf(dst).GetPathId();
        const auto srcVersion = env.SourceSchemaVersion();
        const auto dstVersion = env.DescribeReplicaTable().GetTableSchemaVersion();
        auto probe = std::make_shared<TSchemaChangeProbe>();

        // when
        {
            auto observer = env.BlockSchemaChangeCompletion(probe, NKikimrSchemeObjectEvents::TEvent::kTableTruncated);
            env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (3u, "pending"u);)");
            env.ExecuteSchemeQuery("TRUNCATE TABLE `/Root/src/table`;");
            env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (1u, "new"u), (4u, "later"u);)");
            WaitUntil([&] { return probe->CompletedTx.load() != 0; }, "committed truncate before controller acknowledgement");
            UNIT_ASSERT(env.CountRows(dst) == 0);
            UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplicaTable().GetReplicationConfig().GetLastTruncateTxId(), probe->CompletedTx.load());
        }
        env.RebootController();

        // then
        const auto hasPostBarrierRows = [&] {
            auto result = env.ExecuteDataQuery("SELECT key, value FROM `/Root/dst/table` ORDER BY key;");
            NYdb::TResultSetParser rows(result.GetResultSet(0));
            return rows.TryNextRow() && rows.ColumnParser("key").GetOptionalUint32() == 1
                && rows.ColumnParser("value").GetOptionalUtf8() == "new"
                && rows.TryNextRow() && rows.ColumnParser("key").GetOptionalUint32() == 4
                && rows.ColumnParser("value").GetOptionalUtf8() == "later" && !rows.TryNextRow();
        };
        WaitUntil(hasPostBarrierRows, "post-truncate rows after restart");
        NKikimrSchemeObjectEvents::TEvent event;
        {
            std::lock_guard guard(probe->Lock);
            event = probe->Event;
        }
        UNIT_ASSERT(event.HasTableTruncated());
        UNIT_ASSERT(event.GetTableTruncated().GetBarrierTxId());
        const auto version = env.DescribeReplicaTable().GetTableSchemaVersion();
        UNIT_ASSERT_VALUES_EQUAL(version, dstVersion + 1);
        UNIT_ASSERT_VALUES_EQUAL(env.SourceSchemaVersion(), srcVersion + 1);
        UNIT_ASSERT_VALUES_EQUAL(event.GetTableTruncated().GetSourceSchemaVersion(), srcVersion + 1);
        env.WriteEvent(event);
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `after@as`;");
        WaitUntil([&] { return env.HasAce(dst, "after@as"); }, "event following duplicate truncate");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplicaTable().GetTableSchemaVersion(), version);
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf(dst).GetPathId(), pathId);
        UNIT_ASSERT(hasPostBarrierRows());
        env.ExpectTruncateRejected(dst, "Truncating a replica requires");
        UNIT_ASSERT(hasPostBarrierRows());

        env.ExecuteSchemeQuery("TRUNCATE TABLE `/Root/src/table`;");
        WaitUntil([&] {
            const auto txId = env.DescribeReplicaTable().GetReplicationConfig().GetLastTruncateTxId();
            return txId && txId != probe->CompletedTx.load() && env.CountRows(dst) == 0;
        }, "second distinct truncate");
        const auto second = env.DescribeReplicaTable();
        UNIT_ASSERT_VALUES_EQUAL(second.GetTableSchemaVersion(), dstVersion + 2);
        UNIT_ASSERT_VALUES_EQUAL(env.SourceSchemaVersion(), srcVersion + 2);
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "kept"u);)");
        WaitUntil([&] { return env.CountRows(dst) == 1; }, "write after second truncate");
        env.RebootController();
        env.WriteEvent(event);
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `last@as`;");
        WaitUntil([&] { return env.HasAce(dst, "last@as"); }, "replay of first truncate after second");
        const auto current = env.WaitForTableTarget("/Root/src/table");
        UNIT_ASSERT_VALUES_EQUAL(current.GetId(), initial.GetId());
        UNIT_ASSERT_VALUES_EQUAL(current.GetSrcStreamName(), initial.GetSrcStreamName());
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf(dst).GetPathId(), pathId);
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplicaTable().GetTableSchemaVersion(), dstVersion + 2);
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplicaTable().GetReplicationConfig().GetLastTruncateTxId(),
            second.GetReplicationConfig().GetLastTruncateTxId());
        UNIT_ASSERT(env.CountRows(dst) == 1);
    }

    Y_UNIT_TEST_TWIN(MoveRetiresUnreadTruncateAndKeepsTheReplacement, PartialBarrier) {
        TSchemeObjectEventsEnv env(MakeCatalogFlags(), false, {.SourcePartitions = 2});
        env.WaitForCatalog();
        const auto initial = env.WaitForTableTarget("/Root/src/table");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (1u, "old"u), (3000000000u, "old"u);)");
        env.CreateSourceDir();
        WaitUntil([&] {
            return env.Exists("/Root/dst/dir") && env.CountRows("/Root/dst/table") == 2;
        }, "original row and directory");
        const auto oldDst = env.DescribeSelf("/Root/dst/table");
        const auto lastWalk = env.DescribeReplication().GetSchemaSync().GetLastWalkTime().SerializeAsString();
        auto withheld = std::make_shared<std::atomic<bool>>(false);
        auto forwarded = std::make_shared<std::atomic<bool>>(false);
        {
            auto observer = env.GetRuntime().AddObserver<TEvService::TEvSchemaChangeReport>([=](auto& ev) {
                const auto& report = ev->Get()->Record;
                if (report.GetSchema().HasTruncatedTableId()) {
                    if (PartialBarrier && TWorkerId::Parse(report.GetWorker()).WorkerId() != 0) {
                        *forwarded = true;
                    } else {
                        *withheld = true;
                        ev.Reset();
                    }
                }
            });
            env.ExecuteSchemeQuery("TRUNCATE TABLE `/Root/src/table`;");
            WaitUntil([&] {
                return withheld->load() && (!PartialBarrier || forwarded->load())
                    && env.DescribeReplication().GetSchemaSync().GetLastWalkTime().SerializeAsString() != lastWalk;
            }, "catalog checked while TRUNCATE waits for the table reader");
            UNIT_ASSERT(env.CountRows("/Root/dst/table") == 2u);
            UNIT_ASSERT(!env.DescribeReplicaTable().GetReplicationConfig().GetLastTruncateTxId());

            env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (2u, "moved"u);)");
            env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` RENAME TO `/Root/src/dir/moved`;");
            env.ExecuteSchemeQuery("CREATE TABLE `/Root/src/table` (key Uint32, value Utf8, PRIMARY KEY (key));");
            env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (3u, "replacement"u);)");
            env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `after@as`;");
            WaitUntil([&] {
                return env.HasAce("/Root/dst/table", "after@as") && env.CountRows("/Root/dst/table") == 1
                    && env.CountRows("/Root/dst/dir/moved") == 1;
            }, "events after the retired table barrier");
        }

        const auto moved = env.WaitForTableTarget("/Root/src/dir/moved");
        const auto replacement = env.WaitForTableTarget("/Root/src/table");
        UNIT_ASSERT_UNEQUAL(initial.GetId(), moved.GetId());
        UNIT_ASSERT_UNEQUAL(initial.GetId(), replacement.GetId());
        UNIT_ASSERT_UNEQUAL(moved.GetId(), replacement.GetId());
        UNIT_ASSERT_UNEQUAL(oldDst.GetPathId(), env.DescribeSelf("/Root/dst/table").GetPathId());
        UNIT_ASSERT(!env.DescribeReplicaTable().GetReplicationConfig().GetLastTruncateTxId());
        env.RebootController();
        env.ExecuteSchemeQuery("TRUNCATE TABLE `/Root/src/dir/moved`;");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/dir/moved` (key, value) VALUES (4u, "new"u), (5u, "later"u);)");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/dir/moved` TO `last@as`;");
        WaitUntil([&] {
            return env.HasAce("/Root/dst/dir/moved", "last@as") && env.CountRows("/Root/dst/dir/moved") == 2;
        }, "new generation accepts TRUNCATE");
        const auto result = env.ExecuteDataQuery("SELECT key FROM `/Root/dst/table`;");
        NYdb::TResultSetParser rows(result.GetResultSet(0));
        UNIT_ASSERT(rows.TryNextRow() && rows.ColumnParser("key").GetOptionalUint32() == 3 && !rows.TryNextRow());
        UNIT_ASSERT(env.EventsHealthy());
    }

    void StopCollectingTruncate(bool move, bool done) {
        TSchemeObjectEventsEnv env(MakeCatalogFlags(), false, {.SourcePartitions = 2});
        env.WaitForCatalog();
        const auto initial = env.WaitForTableTarget("/Root/src/table");
        env.CreateSourceDir();
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (1u, "old"u), (3000000000u, "old"u);)");
        WaitUntil([&] {
            return env.Exists("/Root/dst/dir") && env.CountRows("/Root/dst/table") == 2;
        }, "both original partitions");
        {
            // Hold one partition and prevent a walk from retiring the table before the ALTER.
            auto observer = env.GetRuntime().AddObserver([](IEventHandle::TPtr& ev) {
                if (ev->GetTypeRewrite() == TEvService::TEvSchemaChangeReport::EventType) {
                    const auto& report = ev->Get<TEvService::TEvSchemaChangeReport>()->Record;
                    if (report.GetSchema().HasTruncatedTableId() && TWorkerId::Parse(report.GetWorker()).WorkerId() == 0) {
                        ev.Reset();
                    }
                } else if (ev->GetTypeRewrite() == TEvPrivate::EvSchemaRoundResult && ev->HasEvent()
                    && dynamic_cast<TEvPrivate::TEvSchemaRoundResult*>(ev->GetBase()))
                {
                    ev.Reset();
                }
            });
            env.ExecuteSchemeQuery("TRUNCATE TABLE `/Root/src/table`;");
            WaitUntil([&] {
                return env.ReadTableBarrier(initial.GetId()) == std::make_pair(1u, true);
            }, "partially collected truncate with persisted scheme event");
            env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (3u, "after"u);)");
            if (move) {
                env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` RENAME TO `/Root/src/dir/moved`;");
            }
            env.ExecuteSchemeQuery(done
                ? "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');"
                : "ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'PAUSED');");
            WaitUntil([&] {
                const auto state = env.DescribeReplication().GetState();
                return done ? state.HasDone() : state.HasPaused();
            }, "stop while the source marker is unavailable");
            UNIT_ASSERT(env.ReadTableBarrier(initial.GetId()) == std::make_pair(0u, false));
            UNIT_ASSERT(env.CountRows("/Root/dst/table") == 2);
        }

        env.RebootController();
        if (done) {
            UNIT_ASSERT(env.DescribeReplication().GetState().HasDone());
            env.ExecuteDataQuery("UPSERT INTO `/Root/dst/table` (key) VALUES (8u);");
            UNIT_ASSERT(env.CountRows("/Root/dst/table") == 3);
            return;
        }

        env.ExecuteSchemeQuery("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'STANDBY');");
        const TString dst = move ? "/Root/dst/dir/moved" : "/Root/dst/table";
        WaitUntil([&] {
            return env.CountRows(dst) == 1 && (!move || !env.Exists("/Root/dst/table"));
        }, "snapshot or resumed truncate after PAUSE");
        const auto result = env.ExecuteDataQuery(Sprintf("SELECT key FROM `%s`;", dst.c_str()));
        NYdb::TResultSetParser rows(result.GetResultSet(0));
        UNIT_ASSERT(rows.TryNextRow() && rows.ColumnParser("key").GetOptionalUint32() == 3 && !rows.TryNextRow());
        if (!move) {
            UNIT_ASSERT_VALUES_EQUAL(initial.GetId(), env.WaitForTableTarget("/Root/src/table").GetId());
            UNIT_ASSERT(env.DescribeReplicaTable().GetReplicationConfig().GetLastTruncateTxId());
        }
    }

    Y_UNIT_TEST_TWIN(StopCollectingTruncateAfterMove, Done) {
        StopCollectingTruncate(true, Done);
    }

    Y_UNIT_TEST(ReplayCollectingTruncateAfterPause) {
        StopCollectingTruncate(false, false);
    }

    Y_UNIT_TEST(StaleTruncateCannotEraseAnotherGeneration) {
        // given
        TSchemeObjectEventsEnv env(MakeCatalogFlags());
        env.WaitForCatalog();
        const auto original = env.WaitForTableTarget("/Root/src/table");
        const auto src = env.DescribeSelf("/Root/src/table");
        const auto dst = env.DescribeSelf("/Root/dst/table").GetPathId();
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (1u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1; }, "original row");
        env.ExecuteSchemeQuery("TRUNCATE TABLE `/Root/src/table`;");
        WaitUntil([&] {
            return env.DescribeReplicaTable().GetReplicationConfig().GetLastTruncateTxId()
                && env.CountRows("/Root/dst/table") == 0;
        }, "original generation truncated");
        env.ExecuteSchemeQuery("DROP TABLE `/Root/src/table`;");
        env.ExecuteSchemeQuery("CREATE TABLE `/Root/src/table` (key Uint32, value Utf8, PRIMARY KEY(key));");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (9u, "keep"u);)");
        env.RebootController();
        WaitUntil([&] {
            return env.CountRows("/Root/dst/table") == 1 && env.DescribeSelf("/Root/dst/table").GetPathId() != dst;
        }, "current generation");
        const auto current = env.WaitForTableTarget("/Root/src/table");
        UNIT_ASSERT_UNEQUAL(original.GetId(), current.GetId());
        UNIT_ASSERT_UNEQUAL(original.GetSrcStreamName(), current.GetSrcStreamName());
        UNIT_ASSERT_UNEQUAL(src.GetCreateTxId(), env.DescribeSelf("/Root/src/table").GetCreateTxId());
        UNIT_ASSERT(!env.DescribeReplicaTable().GetReplicationConfig().GetLastTruncateTxId());
        const auto version = env.DescribeReplicaTable().GetTableSchemaVersion();

        // when
        auto stale = MakeEvent(10000, "/Root/src/table");
        auto& path = *stale.MutableEntity()->MutablePath();
        path.SetCreateTxId(src.GetCreateTxId());
        path.SetPathType(NKikimrSchemeOp::EPathTypeTable);
        path.MutablePathId()->SetLocalId(src.GetPathId());
        stale.SetVersion(src.GetCreateStep() + 1);
        stale.MutableTableTruncated()->SetBarrierTxId(src.GetCreateTxId() + 1);
        stale.MutableTableTruncated()->SetSourceSchemaVersion(2);
        env.WriteEvent(stale);
        env.WriteEvent(MakeGrantsAltered(10001, "/Root/src", "after@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "after@as"); }, "stale truncate skipped");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplicaTable().GetTableSchemaVersion(), version);
        UNIT_ASSERT(env.CountRows("/Root/dst/table") == 1);
    }

    Y_UNIT_TEST(AdditionalChangefeedRejectsMoveAndTruncateBeforeDataLoss) {
        TSchemeObjectEventsEnv env(MakeCatalogFlags());
        env.WaitForCatalog();
        const auto initial = env.WaitForTableTarget("/Root/src/table");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (9u, "keep"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1; }, "replicated row");
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` ADD CHANGEFEED observer WITH (MODE='KEYS_ONLY', FORMAT='JSON');");
        WaitUntil([&] { return env.FeedReady("/Root/dst/table/observer"); }, "additional changefeed");
        const auto srcVersion = env.SourceSchemaVersion();
        const auto dstVersion = env.DescribeReplicaTable().GetTableSchemaVersion();

        env.ExpectTruncateRejected("/Root/src/table", "Cannot truncate table with CDC streams");
        const auto rename = env.RunSchemeQuery("ALTER TABLE `/Root/src/table` RENAME TO `/Root/src/moved`;");
        UNIT_ASSERT(!rename.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(rename.GetIssues().ToString(), "Cannot move table with cdc streams");
        UNIT_ASSERT_VALUES_EQUAL(env.SourceSchemaVersion(), srcVersion);
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplicaTable().GetTableSchemaVersion(), dstVersion);
        UNIT_ASSERT(env.CountRows("/Root/src/table") == 1 && env.CountRows("/Root/dst/table") == 1);
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` DROP CHANGEFEED observer;");
        WaitUntil([&] { return !env.Exists("/Root/dst/table/observer"); }, "observer removed");
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/table` (key) VALUES (10u);");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 2; }, "writes after rejected changes");
        UNIT_ASSERT_VALUES_EQUAL(env.WaitForTableTarget("/Root/src/table").GetId(), initial.GetId());
    }

    Y_UNIT_TEST(TruncateWithGlobalChangefeedIsRejectedBeforeDataLoss) {
        // given
        TSchemeObjectEventsEnv env(MakeCatalogFlags(), true);
        env.WaitForCatalog();
        WaitUntil([&] { return env.SourceStreamReady(); }, "ready GLOBAL changefeed");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (9u, "keep"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1; }, "replicated GLOBAL row");

        // when
        env.ExpectTruncateRejected("/Root/src/table", "Cannot truncate table with CDC streams");

        // then
        UNIT_ASSERT(env.CountRows("/Root/src/table") == 1);
        UNIT_ASSERT(env.CountRows("/Root/dst/table") == 1);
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

    Y_UNIT_TEST(ShouldSkipGlobalTopicMirrorWhenOptInIsAbsent) {
        // given
        TSchemeObjectEventsEnv env(MakeTopicCatalogFlags(true), true);
        env.WaitForCatalog();

        // when
        env.ExecuteSchemeQuery("CREATE TOPIC `/Root/src/topic`;");

        // then
        WaitUntil([&] { return env.Exists("/Root/dst/topic"); }, "schema-only topic");
        const auto config = env.TopicConfig("/Root/dst/topic");
        UNIT_ASSERT(!config.GetPartitionConfig().HasMirrorFrom());
        UNIT_ASSERT(!config.HasReplicatedConfigVersion());
        const auto report = env.DescribeReplication();
        UNIT_ASSERT_C(!report.GetState().HasError(), report.ShortDebugString());
        UNIT_ASSERT(!AnyOf(report.GetTargets(), [](const auto& target) {
            return target.GetSrcPath() == "/Root/src/topic";
        }));
    }

    Y_UNIT_TEST_TWIN(ShouldCommitGlobalWritesWhenTopicSettingsArePending, WrongGeneration) {
        // given
        TSchemeObjectEventsEnv env(MakeTopicCatalogFlags(true), true, {.IndependentTopicMirrors = true});
        env.WaitForCatalog();
        env.ExecuteSchemeQuery("CREATE TOPIC `/Root/src/topic`;");
        WaitUntil([&] {
            return env.TopicConfig("/Root/dst/topic").HasReplicatedConfigVersion();
        }, "initial mirror configuration");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `before@as`;");
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "before@as"); }, "events before topic alter");
        const auto src = env.DescribeSelf("/Root/src/topic");
        const auto version = env.TopicVersion("/Root/src/topic") + 1;
        std::atomic<bool> pending = true;
        std::atomic<bool> retried = false;
        auto stale = env.GetRuntime().AddObserver<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>([&](auto& ev) {
            if (pending && ev->Get()->GetRecord().GetPath() == "/Root/dst/topic") {
                auto* path = ev->Get()->MutableRecord()->MutablePathDescription();
                auto* config = path->MutablePersQueueGroup()->MutablePQTabletConfig();
                config->SetReplicatedConfigVersion(WrongGeneration ? Max<ui64>() : version - 1);
                auto* source = config->MutableAfterReplicationConfig()->MutableSourcePathId();
                source->SetOwnerId(src.GetSchemeshardId());
                source->SetLocalId(src.GetPathId() + (WrongGeneration ? 1 : 0));
            }
        });
        auto retry = env.GetRuntime().AddObserver<TEvPrivate::TEvSchemeObjectEventApplied>([&](auto& ev) {
            if (ev->Get()->Status == NKikimrScheme::StatusNotAvailable) {
                retried = true;
            }
        });
        env.ExecuteSchemeQuery("ALTER TOPIC `/Root/src/topic` SET (retention_period = Interval('PT2H'));");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `after@as`;");
        WaitUntil([&] { return retried.load(); }, "waiting for matching mirror configuration");
        env.WriteTopic("/Root/src/topic", "independent");
        std::atomic<bool> proposed = false;
        std::atomic<bool> unexpectedPath = false;
        auto proposals = env.GetRuntime().AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&](auto& ev) {
            const auto& tx = ev->Get()->Record.GetTransaction();
            if (tx.HasCommitWrites()) {
                const auto& writes = tx.GetCommitWrites();
                if (writes.TablesSize() != 1 || writes.GetTables(0).GetTablePath() != "/Root/dst/table") {
                    unexpectedPath = true;
                }
                proposed = true;
            }
        });

        // when
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (1u, "during"u);)");

        // then
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "GLOBAL row during topic alter");
        WaitUntil([&] { return env.FeedOffset("/Root/dst/topic") == 1u; }, "independent PQ message");
        UNIT_ASSERT(proposed.load());
        UNIT_ASSERT(!unexpectedPath.load());
        const auto result = env.ExecuteDataQuery("SELECT value FROM `/Root/dst/table` WHERE key = 1u;");
        NYdb::TResultSetParser row(result.GetResultSet(0));
        UNIT_ASSERT(row.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(row.ColumnParser("value").GetOptionalUtf8().value(), "during");
        UNIT_ASSERT(!env.HasAce("/Root/dst/table", "after@as"));
        pending = false;
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "after@as"); }, "event after native alter");
        const auto config = env.TopicConfig("/Root/dst/topic");
        UNIT_ASSERT(config.GetReplicatedConfigVersion() >= version);
        UNIT_ASSERT_VALUES_EQUAL(config.GetPartitionConfig().GetLifetimeSeconds(), 7200);
        UNIT_ASSERT_VALUES_EQUAL(config.GetAfterReplicationConfig().GetSourcePathId().GetLocalId(), src.GetPathId());
    }

    Y_UNIT_TEST(NativeTopicAlterWaitsForReplicatedConfigVersion) {
        // given
        TSchemeObjectEventsEnv env(MakeTopicCatalogFlags(true));
        const auto version = env.WaitForPendingTopicAlter(1);
        const auto consumer = env.TopicConfig("/Root/dst/topic").GetReplicationSourceConsumer();

        // when
        env.ExecuteSchemeQuery("ALTER TOPIC `/Root/src/topic` SET (retention_period = Interval('PT2H'));");

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "marker@as"); }, "event after native alter");
        const auto after = env.TopicConfig("/Root/dst/topic");
        UNIT_ASSERT(after.GetReplicatedConfigVersion() >= version);
        UNIT_ASSERT_VALUES_EQUAL(after.GetPartitionConfig().GetLifetimeSeconds(), 7200);
        UNIT_ASSERT_VALUES_EQUAL(after.GetReplicationSourceConsumer(), consumer);
    }

    Y_UNIT_TEST(NativeTopicAlterUnblocksWhenSourceDisappears) {
        // given
        TSchemeObjectEventsEnv env(MakeTopicCatalogFlags(true));
        env.WaitForPendingTopicAlter(100);

        // when
        env.ExecuteSchemeQuery("DROP TOPIC `/Root/src/topic`;");

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "marker@as"); }, "event after vanished topic");
        UNIT_ASSERT(!env.Exists("/Root/dst/topic"));
    }

    Y_UNIT_TEST_TWIN(NativeTopicAlterDoesNotWaitForOldVersionOnRecreatedMirror, Global) {
        // given
        TSchemeObjectEventsEnv env(MakeTopicCatalogFlags(true), Global, {.IndependentTopicMirrors = Global});
        const auto oldVersion = env.WaitForPendingTopicAlter(100, 6);
        const auto oldPath = env.DescribeSelf("/Root/dst/topic").GetPathId();
        const auto oldConsumer = env.TopicConfig("/Root/dst/topic").GetReplicationSourceConsumer();

        // when
        env.ExecuteSchemeQuery("DROP TOPIC `/Root/src/topic`;");
        env.ExecuteSchemeQuery("CREATE TOPIC `/Root/src/topic`;");
        env.RebootController();
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `after@as`;");

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "marker@as"); }, "old generation released");
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "after@as"); }, "events after topic replacement");
        WaitUntil([&] {
            return env.TopicConfig("/Root/dst/topic").HasReplicatedConfigVersion();
        }, "new topic configuration");
        const auto after = env.TopicConfig("/Root/dst/topic");
        UNIT_ASSERT_VALUES_UNEQUAL(env.DescribeSelf("/Root/dst/topic").GetPathId(), oldPath);
        UNIT_ASSERT_VALUES_UNEQUAL(after.GetReplicationSourceConsumer(), oldConsumer);
        UNIT_ASSERT(after.GetReplicatedConfigVersion() < oldVersion);
        const auto src = env.DescribeSelf("/Root/src/topic");
        UNIT_ASSERT_VALUES_EQUAL(after.GetAfterReplicationConfig().GetSourcePathId().GetLocalId(), src.GetPathId());
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (2u, "after"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "row after mirror replacement");
    }

    Y_UNIT_TEST_TWIN(StaticTopicMirrorReleasesRetiredAlter, RemoveParent) {
        // given
        TSchemeObjectEventsEnv env(MakeStaticTopicFlags());
        env.WaitForStaticMirror();
        const auto src = env.DescribeSelf("/Root/src/dir/topic");
        const auto version = env.TopicConfig("/Root/dst/topic").GetReplicatedConfigVersion() + 100;
        env.ExecuteSchemeQuery("DROP TOPIC `/Root/src/dir/topic`;");
        if (RemoveParent) {
            env.RemoveSourceDir();
        } else {
            env.ExecuteSchemeQuery("CREATE TOPIC `/Root/src/dir/topic`;");
        }

        // when
        env.WriteEvent(MakeTopicAlter(1, "/Root/src/dir/topic", src, version));
        env.WriteEvent(MakeGrantsAltered(2, "/Root/src/table", "marker@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "marker@as"); }, "events after retired static topic");
        UNIT_ASSERT(env.TopicConfig("/Root/dst/topic").GetReplicatedConfigVersion() < version);
    }

    Y_UNIT_TEST_TWIN(StaticTopicMirrorWaitsForIdentityAfterUpgrade, NewerVersion) {
        // given
        TSchemeObjectEventsEnv env(MakeStaticTopicFlags());
        env.WaitForStaticMirror();
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `before@as`;");
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "before@as"); }, "static replication ready");
        const auto version = env.TopicVersion("/Root/src/dir/topic") + 1;
        std::atomic<bool> retried = false;
        auto legacy = env.GetRuntime().AddObserver<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>([&](auto& ev) {
            if (!retried && ev->Get()->GetRecord().GetPath() == "/Root/dst/topic") {
                auto* config = ev->Get()->MutableRecord()->MutablePathDescription()->MutablePersQueueGroup()->MutablePQTabletConfig();
                config->SetReplicatedConfigVersion(NewerVersion ? version - 1 : version);
                config->MutableAfterReplicationConfig()->ClearSourcePathId();
            }
        });
        auto retry = env.GetRuntime().AddObserver<TEvPrivate::TEvSchemeObjectEventApplied>([&](auto& ev) {
            if (ev->Get()->Status == NKikimrScheme::StatusNotAvailable) {
                retried = true;
            }
        });

        // when
        env.ExecuteSchemeQuery("ALTER TOPIC `/Root/src/dir/topic` SET (retention_period = Interval('PT2H'));");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `after@as`;");

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "after@as"); }, "mirror identity restored");
        UNIT_ASSERT(retried.load());
        UNIT_ASSERT_VALUES_EQUAL(env.TopicVersion("/Root/src/dir/topic"), version);
        UNIT_ASSERT_VALUES_EQUAL(env.TopicConfig("/Root/dst/topic").GetPartitionConfig().GetLifetimeSeconds(), 7200);
    }

    Y_UNIT_TEST(StaticTopicMirrorRejectsLowerVersionFromNewGeneration) {
        // given
        TSchemeObjectEventsEnv env(MakeStaticTopicFlags());
        env.WaitForStaticMirror();
        env.ExecuteSchemeQuery("ALTER TOPIC `/Root/src/dir/topic` SET (retention_period = Interval('PT2H'));");
        const auto version = env.TopicVersion("/Root/src/dir/topic");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `before@as`;");
        WaitUntil([&] {
            return env.HasAce("/Root/dst/table", "before@as")
                && env.TopicConfig("/Root/dst/topic").GetReplicatedConfigVersion() >= version;
        }, "original static topic alter");
        const auto original = env.TopicConfig("/Root/dst/topic");
        UNIT_ASSERT_VALUES_EQUAL(original.GetPartitionConfig().GetLifetimeSeconds(), 7200);
        env.RebootController();
        env.ExecuteSchemeQuery("DROP TOPIC `/Root/src/dir/topic`;");
        env.ExecuteSchemeQuery("CREATE TOPIC `/Root/src/dir/topic`;");

        // when
        env.ExecuteSchemeQuery("ALTER TOPIC `/Root/src/dir/topic` SET (retention_period = Interval('PT3H'));");

        // then
        const auto replacement = env.DescribeSelf("/Root/src/dir/topic");
        UNIT_ASSERT_UNEQUAL(replacement.GetPathId(), original.GetAfterReplicationConfig().GetSourcePathId().GetLocalId());
        UNIT_ASSERT(env.TopicVersion("/Root/src/dir/topic") < original.GetReplicatedConfigVersion());
        WaitUntil([&] {
            const auto report = env.DescribeReplication();
            return AnyOf(report.GetTargets(), [](const auto& target) {
                return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                    && TStringBuf(target.GetIssues(0).message()).Contains("no matching source topic generation");
            });
        }, "static mirror rejected the new generation");
        UNIT_ASSERT_VALUES_EQUAL(env.TopicConfig("/Root/dst/topic").GetPartitionConfig().GetLifetimeSeconds(), 7200);
    }

    Y_UNIT_TEST(TopicChangesKeepLocalMirrorWithoutNativeSchemaReplication) {
        // given
        TSchemeObjectEventsEnv env(MakeTopicCatalogFlags(false));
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

    Y_UNIT_TEST_TWIN(ColumnConstraintsRequireOwnershipAndProtocolSupport, Ownership) {
        // given
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(Ownership);
        flags.FeatureFlags.SetEnableAsyncReplicationColumnConstraints(!Ownership);
        TSchemeObjectEventsEnv env(flags);
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer().has_value(); }, "replica and consumer");

        // when
        const auto result = env.RunSchemeQuery(R"(ALTER TABLE `/Root/src/table` ALTER COLUMN value SET DEFAULT "later"u;)");

        // then
        UNIT_ASSERT(!result.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Cannot alter column defaults or NOT NULL");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "writes after rejected default");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplicaTable().GetReplicationConfig().HasOwnerPathId(), Ownership);
    }

    Y_UNIT_TEST_TWIN(AddZeroDefaultOnOwnedReplicaWithRows, Required) {
        // given
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(true);
        flags.FeatureFlags.SetEnableAsyncReplicationColumnConstraints(true);
        TSchemeObjectEventsEnv env(flags);
        env.WaitForTableTarget("/Root/src/table");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, NULL), (20u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 2u; }, "original rows");

        // when
        env.ExecuteSchemeQuery(Required
            ? "ALTER TABLE `/Root/src/table` ADD COLUMN base27 Uint64 NOT NULL DEFAULT 0ul;"
            : "ALTER TABLE `/Root/src/table` ADD COLUMN base27 Uint64 DEFAULT 0ul;");
        env.ExecuteDataQuery("INSERT INTO `/Root/src/table` (key) VALUES (101u);");
        env.RebootController();
        env.ExecuteDataQuery("INSERT INTO `/Root/src/table` (key, base27) VALUES (103u, 42ul);");

        // then
        WaitUntil([&] {
            const auto table = env.DescribeReplicaTable();
            return AnyOf(table.GetColumns(), [&](const auto& column) {
                return column.GetName() == "base27" && column.GetNotNull() == Required
                    && !column.GetIsBuildInProgress() && column.HasDefaultFromLiteral()
                    && column.GetDefaultFromLiteral().value().has_uint64_value()
                    && column.GetDefaultFromLiteral().value().uint64_value() == 0;
            }) && env.CountRows("/Root/dst/table") == 4u && env.EventsHealthy();
        }, "backfill and subsequent writes");
        const auto blocked = env.TryExecuteDataQuery("UPSERT INTO `/Root/dst/table` (key, base27) VALUES (10u, 9ul);");
        UNIT_ASSERT(!blocked.IsSuccess());
        const auto rows = env.ExecuteDataQuery(R"(
            SELECT key FROM `/Root/dst/table` WHERE
                (key = 10u AND value IS NULL AND base27 = 0ul) OR
                (key = 20u AND value = "old"u AND base27 = 0ul) OR
                (key = 101u AND base27 = 0ul) OR (key = 103u AND base27 = 42ul);
        )");
        UNIT_ASSERT_VALUES_EQUAL(rows.GetResultSet(0).RowsCount(), 4);
    }

    Y_UNIT_TEST_TWIN(DefaultAndNotNullWithExistingRows, Global) {
        auto flags = MakeCatalogFlags();
        flags.FeatureFlags.SetEnableAsyncReplicationColumnConstraints(true);
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(Global);
        TSchemeObjectEventsEnv env(flags, Global);
        if (Global) {
            WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer().has_value(); }, "replica and consumer");
        } else {
            env.WaitForCatalog();
        }
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "original row");

        const auto hasColumn = [&](const TString& name, bool notNull, bool hasDefault) {
            const auto table = env.DescribeReplicaTable();
            return AnyOf(table.GetColumns(), [&](const auto& column) {
                return column.GetName() == name && !column.GetIsBuildInProgress() && !column.GetSetNotNullInProgress()
                    && column.GetNotNull() == notNull && column.HasDefaultFromLiteral() == hasDefault;
            });
        };
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ADD COLUMN amount Uint64 DEFAULT 7ul;)");
        WaitUntil([&] { return hasColumn("amount", false, true); }, "nullable default");
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ADD COLUMN total Uint64 NOT NULL DEFAULT 9ul;)");
        WaitUntil([&] { return hasColumn("total", true, true); }, "non-null default");
        auto first = env.ExecuteDataQuery(R"(SELECT key FROM `/Root/dst/table` WHERE amount = 7ul AND total = 9ul;)");
        UNIT_ASSERT_VALUES_EQUAL(first.GetResultSet(0).RowsCount(), 1);

        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ALTER COLUMN amount SET NOT NULL;)");
        WaitUntil([&] { return hasColumn("amount", true, true); }, "validated NOT NULL");
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ALTER COLUMN amount SET DEFAULT 12ul;)");
        env.ExecuteDataQuery(R"(INSERT INTO `/Root/src/table` (key, value) VALUES (11u, "after"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 2u; }, "row with the new default");
        const auto described = env.DescribeReplicaTable();
        const auto* amount = FindIfPtr(described.GetColumns(), [](const auto& column) { return column.GetName() == "amount"; });
        UNIT_ASSERT(amount && amount->HasDefaultFromLiteral());
        UNIT_ASSERT_VALUES_EQUAL(amount->GetDefaultFromLiteral().value().uint64_value(), 12);
        env.RebootController();
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ALTER COLUMN amount DROP NOT NULL;)");
        WaitUntil([&] { return hasColumn("amount", false, true); }, "DROP NOT NULL");
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ALTER COLUMN amount DROP DEFAULT;)");
        WaitUntil([&] { return hasColumn("amount", false, false); }, "DROP DEFAULT");
        env.ExecuteDataQuery(R"(INSERT INTO `/Root/src/table` (key, value) VALUES (12u, "null"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 3u; }, "row without default");

        const auto rows = env.ExecuteDataQuery(R"(
            SELECT key FROM `/Root/dst/table` WHERE total = 9ul AND
                ((key = 10u AND amount = 7ul) OR (key = 11u AND amount = 12ul) OR (key = 12u AND amount IS NULL));
        )");
        UNIT_ASSERT_VALUES_EQUAL(rows.GetResultSet(0).RowsCount(), 3);

        const auto invalid = env.RunSchemeQuery(R"(ALTER TABLE `/Root/src/table` ALTER COLUMN amount SET NOT NULL;)");
        UNIT_ASSERT(!invalid.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(invalid.GetIssues().ToString(), "contain NULL values");
        const auto local = env.RunSchemeQuery(R"(ALTER TABLE `/Root/dst/table` ALTER COLUMN amount SET DEFAULT 5ul;)");
        UNIT_ASSERT(!local.IsSuccess());
        env.ExecuteDataQuery(R"(INSERT INTO `/Root/src/table` (key, value) VALUES (13u, "still nullable"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 4u; }, "writes after rejected changes");
        UNIT_ASSERT(hasColumn("amount", false, false));
    }

    Y_UNIT_TEST_TWIN(AddedColumnUsesMappedSequence, RelativePaths) {
        auto flags = MakeCatalogFlags();
        flags.FeatureFlags.SetEnableAsyncReplicationColumnConstraints(true);
        flags.FeatureFlags.SetEnableRelativePaths(RelativePaths);
        TSchemeObjectEventsEnv env(flags);
        env.WaitForCatalog();
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "original row");
        env.CreateSourceSequence();
        WaitUntil([&] { return env.Exists("/Root/dst/seq"); }, "mapped sequence");
        env.AddSequenceColumn(RelativePaths ? "src/seq" : "seq");
        WaitUntil([&] {
            const auto table = env.DescribeReplicaTable();
            return AnyOf(table.GetColumns(), [](const auto& column) {
                return column.GetName() == "counter" && column.GetDefaultFromSequence() == "/Root/dst/seq";
            });
        }, "mapped sequence default");
        env.ExecuteDataQuery(R"(INSERT INTO `/Root/src/table` (key, value) VALUES (11u, "next"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 2u; }, "sequence row");
        const auto rows = env.ExecuteDataQuery(R"(
            SELECT key FROM `/Root/dst/table` WHERE (key = 10u AND counter IS NULL) OR (key = 11u AND counter = 100);
        )");
        UNIT_ASSERT_VALUES_EQUAL(rows.GetResultSet(0).RowsCount(), 2);

        env.RestartSchemeShardAndController();
        const auto local = TSchemeObjectEventsEnv::EOrigin::Local;
        auto drop = MakeEvent(3, "/Root/src/seq");
        drop.MutableSequenceDropped();
        for (const TString& path : {TString("/Root/src/seq"), TString("/Root/dst/seq")}) {
            const auto result = env.ProposeWithoutController(drop, path, local);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NKikimrScheme::StatusPreconditionFailed, result.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetReason(), "default for a replicated column");
        }
        env.ExecuteSchemeQuery(RelativePaths
            ? "ALTER TABLE `/Root/src/table` ALTER COLUMN counter SET DEFAULT 305l;"
            : "ALTER TABLE `/Root/src/table` ALTER COLUMN counter DROP DEFAULT;");
        const auto result = env.ProposeWithoutController(drop, "/Root/src/seq", local);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NKikimrScheme::StatusAccepted, result.ShortDebugString());
        env.ExecuteDataQuery(R"(INSERT INTO `/Root/src/table` (key, value) VALUES (12u, "after"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 3u; }, "row after removing sequence reference");
        WaitUntil([&] { return !env.Exists("/Root/dst/seq"); }, "sequence released after changing the default");
        const auto after = env.ExecuteDataQuery(RelativePaths
            ? "SELECT key FROM `/Root/dst/table` WHERE key = 12u AND counter = 305;"
            : "SELECT key FROM `/Root/dst/table` WHERE key = 12u AND counter IS NULL;");
        UNIT_ASSERT_VALUES_EQUAL(after.GetResultSet(0).RowsCount(), 1);
    }

    Y_UNIT_TEST(DropSequenceImmediatelyAfterItsColumn) {
        // given
        auto flags = MakeCatalogFlags();
        flags.FeatureFlags.SetEnableAsyncReplicationColumnConstraints(true);
        flags.FeatureFlags.SetEnableRelativePaths(false);
        TSchemeObjectEventsEnv env(flags);
        env.WaitForCatalog();
        env.CreateSourceSequence();
        env.AddSequenceColumn("seq");
        env.ExecuteDataQuery(R"(INSERT INTO `/Root/src/table` (key, value) VALUES (10u, "before"u);)");
        WaitUntil([&] {
            const auto table = env.DescribeReplicaTable();
            return AnyOf(table.GetColumns(), [](const auto& column) {
                return column.GetName() == "counter" && column.GetDefaultFromSequence() == "/Root/dst/seq";
            }) && env.CountRows("/Root/dst/table") == 1u;
        }, "row with sequence default");

        // when
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` DROP COLUMN counter;");
        auto drop = MakeEvent(3, "/Root/src/seq");
        drop.MutableSequenceDropped();
        const auto result = env.ProposeWithoutController(drop, "/Root/src/seq", TSchemeObjectEventsEnv::EOrigin::Local);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NKikimrScheme::StatusAccepted, result.ShortDebugString());
        env.RebootController();
        env.ExecuteDataQuery(R"(INSERT INTO `/Root/src/table` (key, value) VALUES (11u, "after"u);)");

        // then
        WaitUntil([&] {
            const auto table = env.DescribeReplicaTable();
            return !env.Exists("/Root/dst/seq")
                && !AnyOf(table.GetColumns(), [](const auto& column) { return column.GetName() == "counter"; })
                && env.CountRows("/Root/dst/table") == 2u && env.EventsHealthy();
        }, "column and sequence removed in order");
        const auto rows = env.ExecuteDataQuery(R"(
            SELECT key FROM `/Root/dst/table` WHERE (key = 10u AND value = "before"u) OR (key = 11u AND value = "after"u);
        )");
        UNIT_ASSERT_VALUES_EQUAL(rows.GetResultSet(0).RowsCount(), 2);
    }

    Y_UNIT_TEST(AddedColumnRejectsReplacedDefaultSequence) {
        // given
        auto flags = MakeCatalogFlags();
        flags.FeatureFlags.SetEnableAsyncReplicationColumnConstraints(true);
        flags.FeatureFlags.SetEnableRelativePaths(false);
        TSchemeObjectEventsEnv env(flags);
        env.WaitForCatalog();
        env.CreateSourceSequence();
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `afterseq@as`;");
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "afterseq@as"); }, "sequence ownership committed");
        const TString path = "/Root/dst/seq";
        const auto originalId = env.DescribeSelf(path).GetPathId();
        auto drop = MakeEvent(3, "/Root/src/seq");
        drop.MutableSequenceDropped();
        const auto local = TSchemeObjectEventsEnv::EOrigin::Local;
        UNIT_ASSERT_VALUES_EQUAL(env.ProposeWithoutController(drop, path, local).GetStatus(), NKikimrScheme::StatusAccepted);
        UNIT_ASSERT_VALUES_EQUAL(env.ProposeWithoutController(MakeSequenceEvent(4, true), path, local).GetStatus(),
            NKikimrScheme::StatusAccepted);
        const auto replacement = env.DescribeSelf(path).GetPathId();
        UNIT_ASSERT_UNEQUAL(originalId, replacement);
        env.RestartSchemeShardAndController();

        // when
        env.AddSequenceColumn("seq");

        // then
        WaitUntil([&] {
            const auto report = env.DescribeReplication();
            return report.GetState().HasError() && AnyOf(report.GetTargets(), [](const auto& target) {
                return target.IssuesSize() && TStringBuf(target.GetIssues(0).message()).Contains("default sequence");
            });
        }, "stale sequence generation rejected");
        const auto table = env.DescribeReplicaTable();
        UNIT_ASSERT(!AnyOf(table.GetColumns(), [](const auto& column) { return column.GetName() == "counter"; }));
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf(path).GetPathId(), replacement);
    }

    Y_UNIT_TEST(LocalBloomSurvivesColumnBarrier) {
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        flags.FeatureFlags.SetEnableLocalBloomFilterIndex(true);
        TSchemeObjectEventsEnv env(flags);
        WaitUntil([&] { return env.FindEventsConsumer().has_value(); }, "events consumer");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "older"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "first row");

        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ADD INDEX prefix_bloom LOCAL USING bloom_filter
            ON (key) WITH (false_positive_probability=0.03);)");
        WaitUntil([&] { return env.HasIndex("prefix_bloom", NKikimrSchemeOp::EIndexTypeLocalBloomFilter); }, "local index");
        const auto table = env.DescribeReplicaTable();
        UNIT_ASSERT_VALUES_EQUAL(table.GetTableIndexes(0).GetKeyColumnNames(0), "key");
        UNIT_ASSERT_DOUBLES_EQUAL(table.GetTableIndexes(0).GetBloomFilterDescription().GetFalsePositiveProbability(), 0.03, 1e-6);

        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ADD COLUMN stamp Uint32;)");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, stamp) VALUES (11u, 42u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 2u; }, "data after a column barrier");
        UNIT_ASSERT(env.HasIndex("prefix_bloom", NKikimrSchemeOp::EIndexTypeLocalBloomFilter));
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` RENAME INDEX prefix_bloom TO renamed_bloom;)");
        WaitUntil([&] { return env.HasIndex("renamed_bloom", NKikimrSchemeOp::EIndexTypeLocalBloomFilter); }, "local rename");
        env.RebootController();
        const auto renamed = env.DescribeReplicaTable();
        UNIT_ASSERT_VALUES_EQUAL(renamed.TableIndexesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(renamed.GetTableIndexes(0).GetName(), "renamed_bloom");
        UNIT_ASSERT_DOUBLES_EQUAL(renamed.GetTableIndexes(0).GetBloomFilterDescription().GetFalsePositiveProbability(), 0.03, 1e-6);
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` DROP INDEX renamed_bloom;)");
        WaitUntil([&] { return !env.DescribeReplicaTable().TableIndexesSize(); }, "local index drop");
        UNIT_ASSERT(env.CountRows("/Root/dst/table") == 2u);
    }

    Y_UNIT_TEST(AsyncIndexBuildAndRenameWithRows) {
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableAsyncIndexReplication(true);
        TSchemeObjectEventsEnv env(flags);
        WaitUntil([&] { return env.FindEventsConsumer().has_value(); }, "events consumer");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (1u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "row before backfill");

        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ADD INDEX by_value GLOBAL ASYNC ON (value);)");
        WaitUntil([&] { return env.HasIndex("by_value", NKikimrSchemeOp::EIndexTypeGlobalAsync); }, "async index ready");
        WaitUntil([&] { return env.AsyncIndexHasRow("by_value", "old", 1); }, "index backfill");
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` RENAME INDEX by_value TO by_alias;)");
        WaitUntil([&] { return env.HasIndex("by_alias", NKikimrSchemeOp::EIndexTypeGlobalAsync); }, "renamed async index");
        UNIT_ASSERT(!env.HasIndex("by_value", NKikimrSchemeOp::EIndexTypeGlobalAsync));
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (2u, "new"u);)");
        WaitUntil([&] { return env.AsyncIndexHasRow("by_alias", "new", 2); }, "writes after rename");
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` DROP INDEX by_alias;)");
        WaitUntil([&] { return !env.DescribeReplicaTable().TableIndexesSize(); }, "async index drop");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplication().TargetsSize(), 2);
    }

    Y_UNIT_TEST_TWIN(InvalidColumnConstraintEventFailsOnlyEventsTarget, MissingTable) {
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        TSchemeObjectEventsEnv env(flags);
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer().has_value(); }, "replica and consumer");

        auto event = MakeEvent(1, MissingTable ? "/Root/src/missing" : "/Root/src/table");
        event.SetVersion(1);
        auto& changed = *event.MutableColumnConstraintsChanged();
        if (MissingTable) {
            changed.SetBarrierTxId(1);
        }
        auto& column = *changed.AddColumns();
        column.SetName("value");
        column.SetType("Utf8");
        column.SetNotNull(true);
        env.WriteEvent(event);

        const TStringBuf expected = MissingTable ? "matching table target" : "table CDC barrier";
        WaitUntil([&] {
            const auto report = env.DescribeReplication();
            UNIT_ASSERT(report.GetState().HasStandBy());
            return AnyOf(report.GetTargets(), [&](const auto& target) {
                return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                    && TStringBuf(target.GetIssues(0).message()).Contains(expected);
            });
        }, "column constraint event rejected");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, NULL);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "nullable row after rejected event");
    }

    Y_UNIT_TEST(IndexEventBeforeTableStreamDoesNotBlockLaterGrantAfterReboot) {
        // given
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        TSchemeObjectEventsEnv env(flags);
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer().has_value(); }, "replica and consumer");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "ready"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "table stream ready");
        env.ClearStreamTimestamp("/Root/src/table");

        auto event = MakeEvent(1, "/Root/src/table");
        event.SetVersion(1);
        auto& created = *event.MutableIndexCreated();
        created.SetBarrierTxId(1);
        auto& index = *created.MutableDefinition();
        index.SetName("historical");
        index.SetType(NKikimrSchemeOp::EIndexTypeGlobal);
        index.AddKeyColumnNames("value");

        // when
        env.RebootController();
        env.WriteEvent(event);
        env.WriteEvent(MakeGrantsAltered(2, "/Root/src", "marker@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "marker@as"); }, "grant after pre-bootstrap event");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplicaTable().TableIndexesSize(), 0);
        UNIT_ASSERT(env.DescribeReplication().GetState().HasStandBy());
    }

    Y_UNIT_TEST(DisabledAsyncIndexDoesNotBlockEventsOrTableRows) {
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableAsyncIndexReplication(false);
        TSchemeObjectEventsEnv env(flags);
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer().has_value(); }, "replica and consumer");

        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ADD INDEX by_value GLOBAL ASYNC ON (value);)");
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` RENAME INDEX by_value TO by_alias;)");
        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ALTER INDEX by_alias SET (AUTO_PARTITIONING_BY_LOAD=ENABLED);)");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "alive"u);)");
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src` TO `marker@as`;");

        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "row after excluded async index");
        WaitUntil([&] { return env.HasAce("/Root/dst", "marker@as"); }, "grant after excluded async index");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplicaTable().TableIndexesSize(), 0);
        UNIT_ASSERT(env.DescribeReplication().GetState().HasStandBy());
    }

    Y_UNIT_TEST(UniqueIndexJoinsGlobalCommit) {
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableChangefeedsOnIndexTables(true);
        TSchemeObjectEventsEnv env(flags, true);
        WaitUntil([&] { return env.FindEventsConsumer().has_value(); }, "events consumer");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "row before unique index");

        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` ADD INDEX by_value GLOBAL UNIQUE ON (value);)");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "new"u), (20u, "more"u);)");
        WaitUntil([&] { return env.HasIndex("by_value", NKikimrSchemeOp::EIndexTypeGlobalUnique); }, "unique index ready");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 2u; }, "rows after unique index");
        const auto rows = env.ExecuteDataQuery(R"(SELECT key FROM `/Root/dst/table` VIEW by_value WHERE value = "new"u;)");
        UNIT_ASSERT_VALUES_EQUAL(rows.GetResultSet(0).RowsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplication().TargetsSize(), 3);

        env.ExecuteSchemeQuery(R"(ALTER TABLE `/Root/src/table` DROP INDEX by_value;)");
        WaitUntil([&] { return !env.DescribeReplicaTable().TableIndexesSize(); }, "unique index removal");
        WaitUntil([&] { return env.DescribeReplication().TargetsSize() == 2; }, "unique index stream removal");
    }

    void CheckIndexReplacementBehindChangefeed(bool unique, bool forceDone) {
        // given
        auto flags = MakeCatalogFlags();
        flags.FeatureFlags.SetEnableChangefeedsOnIndexTables(true);
        TSchemeObjectEventsEnv env(flags, true, {.ExactGlobalPair = true});
        WaitUntil([&] { return env.SourceStreamReady() && env.FindEventsConsumer().has_value(); }, "replication streams");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "first row");
        env.ExecuteSchemeQuery(unique ? "ALTER TABLE `/Root/src/table` ADD INDEX old_idx GLOBAL UNIQUE ON (value);"
                                      : "ALTER TABLE `/Root/src/table` ADD INDEX old_idx GLOBAL SYNC ON (value);");
        const auto type = unique ? NKikimrSchemeOp::EIndexTypeGlobalUnique : NKikimrSchemeOp::EIndexTypeGlobal;
        WaitUntil([&] { return env.HasIndex("old_idx", type); }, "ready old index");
        const auto report = env.DescribeReplication();
        const auto& targets = report.GetTargets();
        const auto index = FindIf(targets, [](const auto& target) {
            return target.GetSrcPath() == "/Root/src/table/old_idx";
        });
        UNIT_ASSERT(index != targets.end());
        const auto tid = index->GetId();
        auto& runtime = env.GetRuntime();
        auto hidden = std::make_shared<std::atomic<bool>>(false);
        auto delayed = std::make_shared<std::atomic<bool>>(false);
        auto holdHeartbeats = runtime.AddObserver([tid, delayed](IEventHandle::TPtr& ev) {
            if ((ev->GetTypeRewrite() == TEvService::EvHeartbeat
                    && ev->Get<TEvService::TEvHeartbeat>()->Record.GetWorker().GetTargetId() == tid)
                || (ev->GetTypeRewrite() == TEvService::EvIndexBuildProgress
                    && ev->Get<TEvService::TEvIndexBuildProgress>()->Record.GetWorker().GetTargetId() == tid))
            {
                *delayed = true;
                ev.Reset();
            }
        });
        WaitUntil([&] { return delayed->load(); }, "old index heartbeat");

        // when
        {
            auto failedRead = std::make_shared<std::atomic<bool>>(false);
            auto transient = runtime.AddObserver<TEvYdbProxy::TEvDescribeTableResponse>([&runtime, failedRead](auto& ev) {
                const auto& result = ev->Get()->Result;
                if (!result.IsSuccess() || failedRead->load()) {
                    return;
                }
                const auto streams = result.GetTableDescription().GetChangefeedDescriptions();
                for (const auto& stream : streams) {
                    if (AnyOf(stream.GetAttributes(), [](const auto& attr) {
                        return TStringBuf(attr.first).StartsWith(NSchemeObjectEvents::RetiredIndexAttribute);
                    }) && !failedRead->exchange(true)) {
                        auto* failure = new TEvYdbProxy::TEvDescribeTableResponse(
                            NYdb::TStatus(NYdb::EStatus::UNAVAILABLE, {}), Ydb::Table::DescribeTableResult(),
                            NYdb::NTable::TDescribeTableSettings());
                        runtime.SendAsync(new IEventHandle(ev->GetRecipientRewrite(), ev->Sender, failure, 0, ev->Cookie), 0);
                        ev.Reset();
                        return;
                    }
                }
            });
            auto stopRetirement = runtime.AddObserver([hidden](IEventHandle::TPtr& ev) {
                if (ev->GetTypeRewrite() == TEvPrivate::EvIndexRetired && ev->HasEvent()) {
                    const auto* retired = dynamic_cast<TEvPrivate::TEvIndexRetired*>(ev->GetBase());
                    if (retired && !retired->Prepare) {
                        *hidden = true;
                        ev.Reset();
                    }
                }
            });
            std::mutex lock;
            TVector<TAutoPtr<IEventHandle>> reports;
            auto stopReports = runtime.AddObserver<TEvService::TEvSchemaChangeReport>([&](auto& ev) {
                if (ev->Get()->Record.HasWorker() && ev->Get()->Record.GetSchema().ChangefeedIdsSize()) {
                    std::lock_guard guard(lock);
                    reports.emplace_back(ev.Release());
                }
            });
            env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` ADD CHANGEFEED feed WITH (MODE='KEYS_ONLY', FORMAT='JSON');");
            WaitUntil([&] {
                std::lock_guard guard(lock);
                return !reports.empty();
            }, "earlier schema barrier");
            env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` RENAME INDEX old_idx TO new_idx;");
            env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "new"u), (20u, "second"u);)");
            stopReports.Remove();
            {
                std::lock_guard guard(lock);
                for (auto& ev : reports) {
                    runtime.Send(ev.Release());
                }
            }
            WaitUntil([&] { return hidden->load(); }, "durable hidden generation");
            UNIT_ASSERT(failedRead->load());
            const auto table = env.DescribeReplicaTable();
            UNIT_ASSERT_VALUES_EQUAL(table.TableIndexesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(table.GetTableIndexes(0).GetName(), "old_idx");
            UNIT_ASSERT_VALUES_EQUAL(table.GetTableIndexes(0).GetState(), NKikimrSchemeOp::EIndexStateNotReady);
            UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplication().TargetsSize(), targets.size());
            if (forceDone) {
                env.RebootController();
                env.ExecuteSchemeQuery("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
                WaitUntil([&] { return env.DescribeReplication().GetState().HasError(); }, "unsafe forced completion");
                const auto failure = env.DescribeReplication();
                UNIT_ASSERT_STRING_CONTAINS(failure.GetState().GetError().GetIssues(0).message(), "index replacement");
                env.RebootController();
                UNIT_ASSERT(env.DescribeReplication().GetState().HasError());
                env.ExecuteSchemeQuery("DROP ASYNC REPLICATION `/Root/replication` CASCADE FORCE;");
                UNIT_ASSERT(!env.Exists("/Root/dst/table"));
                return;
            }
        }
        env.RebootController();

        // then
        WaitUntil([&] { return env.FeedReady("/Root/dst/table/feed"); }, "earlier barrier after restart");
        WaitUntil([&] { return env.HasIndex("new_idx", type); }, "new index after restart");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 2u; }, "new rows");
        UNIT_ASSERT(!env.HasIndex("old_idx", type));
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplication().TargetsSize(), targets.size());
        const auto rows = env.ExecuteDataQuery(R"(SELECT key FROM `/Root/dst/table` VIEW new_idx WHERE value = "new"u;)");
        UNIT_ASSERT_VALUES_EQUAL(rows.GetResultSet(0).RowsCount(), 1);
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (30u, "live"u);)");
        WaitUntil([&] { return env.AsyncIndexHasRow("new_idx", "live", 30); }, "new index consumes changes");
    }

    Y_UNIT_TEST_TWIN(IndexReplacementBehindChangefeed, Unique) {
        CheckIndexReplacementBehindChangefeed(Unique, false);
    }

    Y_UNIT_TEST(ForceDoneWithHiddenIndexAfterRestart) {
        CheckIndexReplacementBehindChangefeed(false, true);
    }

    void CheckForceDoneWithPendingGlobalWrite(bool exact, bool missing) {
        // given
        TSchemeObjectEventsEnv env(MakeCatalogFlags(), true, {.ExactGlobalPair = exact});
        env.WaitForCatalog();
        const auto table = env.WaitForTableTarget("/Root/src/table");
        env.ExecuteDataQuery("UPSERT INTO `/Root/src/table` (key) VALUES (10u);");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "first global write");
        const auto original = env.ReadStreamTxId(table.GetId());
        UNIT_ASSERT(original);
        auto delayed = std::make_shared<std::atomic<bool>>(false);
        auto assigned = std::make_shared<std::atomic<bool>>(false);
        auto& runtime = env.GetRuntime();
        auto attempts = std::make_shared<std::atomic<ui32>>(0);
        auto failDescribe = std::make_shared<std::atomic<bool>>(false);
        const TString path = "/Root/src/table/" + table.GetSrcStreamName();
        auto describe = runtime.AddObserver<TEvYdbProxy::TEvDescribeTopicRequest>([=, &runtime](auto& ev) {
            if (failDescribe->load() && std::get<TString>(ev->Get()->GetArgs()) == path) {
                ++*attempts;
                auto* failure = new TEvYdbProxy::TEvDescribeTopicResponse(
                    NYdb::TStatus(NYdb::EStatus::SCHEME_ERROR, {}), Ydb::Topic::DescribeTopicResult());
                runtime.SendAsync(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(), failure, 0, ev->Cookie), 0);
                ev.Reset();
            }
        });
        {
            auto hold = runtime.AddObserver([tid = table.GetId(), delayed, assigned](IEventHandle::TPtr& ev) {
                if (ev->GetTypeRewrite() == TEvService::EvHeartbeat
                    && ev->Get<TEvService::TEvHeartbeat>()->Record.GetWorker().GetTargetId() == tid)
                {
                    *delayed = true;
                    ev.Reset();
                } else if (ev->GetTypeRewrite() == TEvService::EvTxIdResult
                    && ev->Get<TEvService::TEvTxIdResult>()->Record.VersionTxIdsSize())
                {
                    *assigned = true;
                }
            });
            WaitUntil([&] { return delayed->load(); }, "hold table heartbeat");
            *assigned = false;
            env.ExecuteDataQuery("UPSERT INTO `/Root/src/table` (key) VALUES (20u);");
            WaitUntil([&] { return assigned->load(); }, "assigned write before FORCE DONE");

            // when
            env.ExecuteSchemeQuery("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
            UNIT_ASSERT(!env.DescribeReplication().GetState().HasDone());
            UNIT_ASSERT(env.CountRows("/Root/dst/table") == 1u);
            UNIT_ASSERT(env.ReadDeferredAlter());
            *failDescribe = missing;
            env.RebootController();
        }

        // then
        if (missing) {
            WaitUntil([&] { return env.DescribeReplication().GetState().HasError(); }, "missing feed during GLOBAL drain");
            UNIT_ASSERT_VALUES_EQUAL(attempts->load(), 2u);
            UNIT_ASSERT_STRING_CONTAINS(env.DescribeReplication().ShortDebugString(), "original replication changefeed generation");
            UNIT_ASSERT(!env.ReadDeferredAlter());
            env.RebootController();
            UNIT_ASSERT(env.DescribeReplication().GetState().HasError());
            UNIT_ASSERT_VALUES_EQUAL(env.ReadStreamTxId(table.GetId()), original);
            UNIT_ASSERT(!env.ReadDeferredAlter());
            UNIT_ASSERT_VALUES_EQUAL(env.CountRows("/Root/dst/table"), 1u);
            return;
        }
        WaitUntil([&] { return env.DescribeReplication().GetState().HasDone(); }, "commit after feed revalidation");
        UNIT_ASSERT(env.CountRows("/Root/dst/table") == 2u);
    }

    Y_UNIT_TEST_TWIN(ForceDoneRecoversPendingGlobalWriteWithoutIndexes, Exact) {
        CheckForceDoneWithPendingGlobalWrite(Exact, false);
    }

    Y_UNIT_TEST_TWIN(ForceDoneDetectsMissingGlobalStreamAfterReboot, Exact) {
        CheckForceDoneWithPendingGlobalWrite(Exact, true);
    }

    void CheckLegacyGlobalIndexStream(bool missing, bool replaced) {
        // given
        auto flags = MakeCatalogFlags();
        flags.FeatureFlags.SetEnableChangefeedsOnIndexTables(true);
        TSchemeObjectEventsEnv env(flags, true, {.ExactGlobalPair = true});
        env.WaitForCatalog();
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "first row");
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` ADD INDEX old_idx GLOBAL SYNC ON (value);");
        WaitUntil([&] { return env.HasIndex("old_idx", NKikimrSchemeOp::EIndexTypeGlobal); }, "ready index");
        const auto report = env.DescribeReplication();
        const auto& targets = report.GetTargets();
        const auto index = FindIf(targets, [](const auto& target) {
            return target.GetSrcPath() == "/Root/src/table/old_idx";
        });
        UNIT_ASSERT(index != targets.end());
        const auto tid = index->GetId();
        const auto original = env.ReadStreamTxId(tid);
        UNIT_ASSERT(original);
        env.ClearStreamTimestamp(index->GetSrcPath());
        auto& runtime = env.GetRuntime();
        auto attempts = std::make_shared<std::atomic<ui32>>(0);
        auto started = std::make_shared<std::atomic<bool>>(false);
        auto run = runtime.AddObserver<TEvService::TEvRunWorker>([tid, started](auto& ev) {
            if (TWorkerId::Parse(ev->Get()->Record.GetWorker()).TargetId() == tid) {
                *started = true;
            }
        });
        auto describe = runtime.AddObserver<TEvYdbProxy::TEvDescribeTopicRequest>([=, &runtime](auto& ev) {
            if (std::get<TString>(ev->Get()->GetArgs()).StartsWith("/Root/src/table/old_idx/")) {
                const auto attempt = ++*attempts;
                if (missing || (replaced && attempt > 1)) {
                    Ydb::Topic::DescribeTopicResult topic;
                    if (replaced) {
                        topic.mutable_self()->mutable_created_at()->set_tx_id(original + 1);
                        topic.add_partitions()->set_partition_id(0);
                    }
                    auto* response = new TEvYdbProxy::TEvDescribeTopicResponse(
                        NYdb::TStatus(missing ? NYdb::EStatus::SCHEME_ERROR : NYdb::EStatus::SUCCESS, {}), std::move(topic));
                    runtime.SendAsync(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(), response, 0, ev->Cookie), 0);
                    ev.Reset();
                }
            }
        });

        // when
        env.RebootController();

        // then
        WaitUntil([&] { return attempts->load() > 0; }, "describe the original index stream");
        if (missing || replaced) {
            WaitUntil([&] { return env.DescribeReplication().GetState().HasError(); }, "missing or replaced index feed");
            UNIT_ASSERT_STRING_CONTAINS(env.DescribeReplication().ShortDebugString(), "original replication changefeed generation");
            if (replaced) {
                UNIT_ASSERT_VALUES_EQUAL(attempts->load(), 3u);
                UNIT_ASSERT_VALUES_EQUAL(env.ReadStreamTxId(tid), original);
            }
            UNIT_ASSERT(!started->load());
            env.RebootController();
            UNIT_ASSERT(env.DescribeReplication().GetState().HasError());
            UNIT_ASSERT(!started->load());
            UNIT_ASSERT(env.HasIndex("old_idx", NKikimrSchemeOp::EIndexTypeGlobal));
            UNIT_ASSERT(env.CountRows("/Root/dst/table") == 1u);
            return;
        }
        WaitUntil([&] { return env.ReadStreamTxId(tid) == original; }, "persist the original index feed generation");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (20u, "new"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 2u; }, "global writes resume");
        WaitUntil([&] { return env.AsyncIndexHasRow("old_idx", "new", 20); }, "recovered index receives the write");
    }

    Y_UNIT_TEST_TWIN(RecoverLegacyGlobalIndexStream, Missing) {
        CheckLegacyGlobalIndexStream(Missing, false);
    }

    Y_UNIT_TEST(RejectChangedIndexFeedAfterLegacyRecovery) {
        CheckLegacyGlobalIndexStream(false, true);
    }

    Y_UNIT_TEST_TWIN(WaitForDelayedDropBeforeReusingGlobalIndexName, Unique) {
        // given
        auto flags = MakeCatalogFlags();
        flags.FeatureFlags.SetEnableChangefeedsOnIndexTables(true);
        TSchemeObjectEventsEnv env(flags, true, {.ExactGlobalPair = true});
        env.WaitForCatalog();
        const auto table = env.WaitForTableTarget("/Root/src/table");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "first row");
        const auto add = Unique ? "ALTER TABLE `/Root/src/table` ADD INDEX old_idx GLOBAL UNIQUE ON (value);"
                                : "ALTER TABLE `/Root/src/table` ADD INDEX old_idx GLOBAL SYNC ON (value);";
        const auto type = Unique ? NKikimrSchemeOp::EIndexTypeGlobalUnique : NKikimrSchemeOp::EIndexTypeGlobal;
        env.ExecuteSchemeQuery(add);
        WaitUntil([&] { return env.HasIndex("old_idx", type); }, "ready old index");
        const auto oldId = env.DescribeReplicaTable().GetTableIndexes(0).GetLocalPathId();
        const auto report = env.DescribeReplication();
        const auto& targets = report.GetTargets();
        const auto index = FindIf(targets, [](const auto& target) {
            return target.GetSrcPath() == "/Root/src/table/old_idx";
        });
        UNIT_ASSERT(index != targets.end());
        const auto tid = index->GetId();
        const auto original = env.ReadStreamTxId(tid);
        UNIT_ASSERT(original);
        auto& runtime = env.GetRuntime();
        auto delayed = std::make_shared<std::atomic<bool>>(false);
        auto hold = runtime.AddObserver<TEvService::TEvSchemaChangeReport>([delayed, base = table.GetId()](auto& ev) {
            const auto& report = ev->Get()->Record;
            if (report.GetWorker().GetTargetId() == base && report.GetSchema().HasIndexes()
                && !report.GetSchema().GetIndexes().ItemsSize())
            {
                *delayed = true;
                ev.Reset();
            }
        });

        // when
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` DROP INDEX old_idx;");
        WaitUntil([&] { return delayed->load(); }, "hold the base table DROP marker");
        env.ExecuteSchemeQuery(add);
        auto started = std::make_shared<std::atomic<bool>>(false);
        auto inspected = std::make_shared<std::atomic<bool>>(false);
        auto retried = std::make_shared<std::atomic<bool>>(false);
        auto observe = runtime.AddObserver([=](IEventHandle::TPtr& ev) {
            if (ev->GetTypeRewrite() == TEvYdbProxy::EvDescribeTableRequest) {
                const auto& request = ev->Get<TEvYdbProxy::TEvDescribeTableRequest>()->GetArgs();
                if (std::get<TString>(request).StartsWith("/Root/src/table/old_idx/")) {
                    *inspected = true;
                }
            } else if (ev->GetTypeRewrite() == TEvYdbProxy::EvDescribeTopicRequest && inspected->load()) {
                const auto& request = ev->Get<TEvYdbProxy::TEvDescribeTopicRequest>()->GetArgs();
                if (std::get<TString>(request).StartsWith("/Root/src/table/old_idx/")) {
                    *retried = true;
                }
            } else if (ev->GetTypeRewrite() == TEvService::EvRunWorker
                && ev->Get<TEvService::TEvRunWorker>()->Record.GetWorker().GetTargetId() == tid)
            {
                *started = true;
            }
        });
        env.RebootController();
        WaitUntil([&] {
            return retried->load() || env.DescribeReplication().GetState().HasError();
        }, "retry after checking index generation");

        // then
        UNIT_ASSERT(!env.DescribeReplication().GetState().HasError());
        UNIT_ASSERT(retried->load());
        UNIT_ASSERT(!started->load());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadStreamTxId(tid), original);
        const auto beforeDrop = env.DescribeReplicaTable();
        UNIT_ASSERT_VALUES_EQUAL(beforeDrop.TableIndexesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(beforeDrop.GetTableIndexes(0).GetLocalPathId(), oldId);
        hold.Remove();
        WaitUntil([&] {
            const auto replica = env.DescribeReplicaTable();
            return replica.TableIndexesSize() == 1 && replica.GetTableIndexes(0).GetLocalPathId() != oldId
                && replica.GetTableIndexes(0).GetName() == "old_idx" && replica.GetTableIndexes(0).GetType() == type
                && replica.GetTableIndexes(0).GetState() == NKikimrSchemeOp::EIndexStateReady;
        }, "new index after the delayed DROP");
        const auto updated = env.DescribeReplication();
        const auto replacement = FindIf(updated.GetTargets(), [](const auto& target) {
            return target.GetSrcPath() == "/Root/src/table/old_idx";
        });
        UNIT_ASSERT(replacement != updated.GetTargets().end());
        UNIT_ASSERT_UNEQUAL(replacement->GetId(), tid);
        const auto current = env.ReadStreamTxId(replacement->GetId());
        UNIT_ASSERT(current);
        UNIT_ASSERT_UNEQUAL(current, original);
        WaitUntil([&] { return env.AsyncIndexHasRow("old_idx", "old", 10); }, "new index contains old row");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (20u, "live"u);)");
        WaitUntil([&] { return env.AsyncIndexHasRow("old_idx", "live", 20); }, "new index consumes changes");
        UNIT_ASSERT(!started->load());
        UNIT_ASSERT(env.EventsHealthy());
    }

    Y_UNIT_TEST_TWIN(ForceDoneWithPendingWriteBeforeIndexReplacement, Reboot) {
        // given
        auto flags = MakeCatalogFlags();
        flags.FeatureFlags.SetEnableChangefeedsOnIndexTables(true);
        TSchemeObjectEventsEnv env(flags, true, {.ExactGlobalPair = true});
        env.WaitForCatalog();
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "first row");
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` ADD INDEX old_idx GLOBAL SYNC ON (value);");
        WaitUntil([&] { return env.HasIndex("old_idx", NKikimrSchemeOp::EIndexTypeGlobal); }, "ready old index");
        const auto report = env.DescribeReplication();
        UNIT_ASSERT(report.GetConsistencySettings().GetGlobal().GetExactSchemaVersions());
        const auto& targets = report.GetTargets();
        const auto index = FindIf(targets, [](const auto& target) {
            return target.GetSrcPath() == "/Root/src/table/old_idx";
        });
        UNIT_ASSERT(index != targets.end());
        const auto oldId = env.DescribeReplicaTable().GetTableIndexes(0).GetLocalPathId();
        auto& runtime = env.GetRuntime();
        auto delayed = std::make_shared<std::atomic<bool>>(false);
        auto assigned = std::make_shared<std::atomic<bool>>(false);
        auto prepared = std::make_shared<std::atomic<bool>>(false);
        auto hold = runtime.AddObserver([tid = index->GetId(), delayed, assigned, prepared](IEventHandle::TPtr& ev) {
            if ((ev->GetTypeRewrite() == TEvService::EvHeartbeat
                    && ev->Get<TEvService::TEvHeartbeat>()->Record.GetWorker().GetTargetId() == tid)
                || (ev->GetTypeRewrite() == TEvService::EvIndexBuildProgress
                    && ev->Get<TEvService::TEvIndexBuildProgress>()->Record.GetWorker().GetTargetId() == tid))
            {
                *delayed = true;
                ev.Reset();
            } else if (ev->GetTypeRewrite() == TEvService::EvTxIdResult
                && ev->Get<TEvService::TEvTxIdResult>()->Record.VersionTxIdsSize())
            {
                *assigned = true;
            } else if (ev->GetTypeRewrite() == TEvService::EvSchemaChangeReport
                && ev->Get<TEvService::TEvSchemaChangeReport>()->Record.GetSchema().HasReplacedIndex())
            {
                ev.Reset();
            } else if (ev->GetTypeRewrite() == TEvService::EvSchemeObjectEventReport) {
                NKikimrSchemeObjectEvents::TEvent event;
                if (event.ParseFromString(ev->Get<TEvService::TEvSchemeObjectEventReport>()->Record.GetEvent())
                    && event.GetIndexCreated().HasReplacedIndex())
                {
                    ev.Reset();
                }
            } else if (Reboot && ev->GetTypeRewrite() == TEvPrivate::EvIndexRetired && ev->HasEvent()) {
                const auto* retired = dynamic_cast<TEvPrivate::TEvIndexRetired*>(ev->GetBase());
                if (retired && retired->Prepare && !prepared->exchange(true)) {
                    ev.Reset();
                }
            }
        });
        WaitUntil([&] { return delayed->load(); }, "old index heartbeat");
        *assigned = false;
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (20u, "pending"u);)");
        WaitUntil([&] { return assigned->load(); }, "pending exact write");

        // when
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` RENAME INDEX old_idx TO new_idx;");
        env.ExecuteSchemeQuery("ALTER ASYNC REPLICATION `/Root/replication` SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');");
        if (Reboot) {
            WaitUntil([&] { return prepared->load(); }, "retirement before either replacement report");
            env.RebootController();
        }

        // then
        WaitUntil([&] { return env.DescribeReplication().GetState().HasError(); }, "out-of-range index replacement");
        const auto failure = env.DescribeReplication();
        UNIT_ASSERT_STRING_CONTAINS(failure.GetState().GetError().GetIssues(0).message(), "index replacement");
        const auto table = env.DescribeReplicaTable();
        UNIT_ASSERT_VALUES_EQUAL(table.TableIndexesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(table.GetTableIndexes(0).GetLocalPathId(), oldId);
        UNIT_ASSERT_VALUES_EQUAL(table.GetTableIndexes(0).GetState(), NKikimrSchemeOp::EIndexStateReady);
        UNIT_ASSERT_VALUES_EQUAL(env.CountRows("/Root/dst/table").value_or(0), 1u);
    }

    Y_UNIT_TEST(DelayedRenameEventKeepsOldIndexHidden) {
        // given
        auto flags = MakeCatalogFlags();
        flags.FeatureFlags.SetEnableChangefeedsOnIndexTables(true);
        TSchemeObjectEventsEnv env(flags, true, {.ExactGlobalPair = true});
        WaitUntil([&] { return env.SourceStreamReady() && env.FindEventsConsumer().has_value(); }, "replication streams");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "old"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u; }, "first row");
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` ADD INDEX old_idx GLOBAL SYNC ON (value);");
        WaitUntil([&] { return env.HasIndex("old_idx", NKikimrSchemeOp::EIndexTypeGlobal); }, "ready old index");
        const auto oldId = env.DescribeReplicaTable().GetTableIndexes(0).GetLocalPathId();
        const auto previousTargets = env.DescribeReplication().TargetsSize();

        // when
        auto delayed = std::make_shared<std::atomic<bool>>(false);
        {
            auto stopEvent = env.GetRuntime().AddObserver<TEvService::TEvSchemeObjectEventReport>([delayed](auto& ev) {
                NKikimrSchemeObjectEvents::TEvent event;
                if (event.ParseFromString(ev->Get()->Record.GetEvent()) && event.GetIndexCreated().HasReplacedIndex()) {
                    *delayed = true;
                    ev.Reset();
                }
            });
            env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` RENAME INDEX old_idx TO new_idx;");
            env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "changed"u);)");
            WaitUntil([&] {
                const auto table = env.DescribeReplicaTable();
                return delayed->load() && table.TableIndexesSize() == 1 && table.GetTableIndexes(0).GetLocalPathId() == oldId
                    && table.GetTableIndexes(0).GetState() == NKikimrSchemeOp::EIndexStateNotReady
                    && env.DescribeReplication().TargetsSize() == previousTargets - 1;
            }, "hidden index while the replacement event is absent");
        }

        // then
        env.RebootController();
        WaitUntil([&] { return env.HasIndex("new_idx", NKikimrSchemeOp::EIndexTypeGlobal); }, "replacement after restart");
        UNIT_ASSERT_UNEQUAL(env.DescribeReplicaTable().GetTableIndexes(0).GetLocalPathId(), oldId);
        WaitUntil([&] { return env.AsyncIndexHasRow("new_idx", "changed", 10); }, "new generation data");
        UNIT_ASSERT(!env.AsyncIndexHasRow("new_idx", "old", 10));
    }

    void CheckSpecialIndex(const TString& kind, NKikimrSchemeOp::EIndexType type, bool compact, ui32 parts) {
        // given
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableChangefeedsOnIndexTables(true);
        flags.FeatureFlags.SetEnableCompactFulltextIndex(compact);
        flags.FeatureFlags.SetEnableHnswIndex(true);
        flags.FeatureFlags.SetEnableRebuildIndex(true);
        TSchemeObjectEventsEnv env(flags, true);
        WaitUntil([&] { return env.FindEventsConsumer().has_value() && env.SourceStreamReady(); }, "replication streams");
        const bool vector = kind == "vector_kmeans_tree" || kind == "hnsw";
        const bool json = kind == "json";
        TString clause;
        TString filter;
        TString column;
        TString match;
        TString other;
        if (vector) {
            env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` ADD COLUMN embedding String;");
            column = "embedding";
            clause = " ON (embedding) WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=2";
            clause += kind == "hnsw" ? ", min_rows=1)" : ")";
            filter = " ORDER BY Knn::EuclideanDistance(embedding, Knn::ToBinaryStringFloat([1.0f,0.0f])) LIMIT 1";
            match = R"sql(Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"))sql";
            other = R"sql(Untag(Knn::ToBinaryStringFloat([9.0f, 0.0f]), "FloatVector"))sql";
        } else if (json) {
            env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` ADD COLUMN document Json;");
            column = "document";
            clause = " ON (document)";
            filter = " WHERE JSON_EXISTS(document,'$.cobalt')";
            match = R"sql(CAST('{"cobalt":true}' AS Json))sql";
            other = R"sql(CAST('{"gold":true}' AS Json))sql";
        } else {
            column = "value";
            clause = " ON (value) WITH (tokenizer=standard, use_filter_lowercase=true)";
            filter = " WHERE FulltextMatch(value,'cobalt')";
            match = "'cobalt blue'u";
            other = "'gold'u";
        }
        const auto upsert = [&](ui32 key, const TString& value) {
            env.ExecuteDataQuery(Sprintf("UPSERT INTO `/Root/src/table` (key, %s) VALUES (%uu, %s);",
                column.c_str(), key, value.c_str()));
        };
        const auto verify = [&](const TString& name, ui32 key) {
            const auto result = env.ExecuteDataQuery("SELECT key FROM `/Root/dst/table` VIEW " + name + filter + ";");
            NYdb::TResultSetParser rows(result.GetResultSet(0));
            return rows.TryNextRow() && rows.ColumnParser("key").GetOptionalUint32() == key && !rows.TryNextRow();
        };
        upsert(1, match);
        for (ui32 key = 2; key <= 4; ++key) {
            upsert(key, vector ? Sprintf(R"sql(Untag(Knn::ToBinaryStringFloat([%u.0f, 0.0f]), "FloatVector"))sql", key) : other);
        }
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 4; }, "rows before index build");

        // when
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` ADD INDEX by_term GLOBAL USING " + kind + clause + ";");
        WaitUntil([&] { return env.HasIndex("by_term", type); }, "index backfill");
        UNIT_ASSERT(verify("by_term", 1));
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplication().TargetsSize(), 2 + parts);
        upsert(1, other);
        upsert(5, match);
        env.ExecuteDataQuery("DELETE FROM `/Root/src/table` WHERE key = 4u;");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 4 && verify("by_term", 5); }, "posting updates");
        if (vector) {
            const auto previous = env.DescribeReplicaTable().GetTableIndexes(0).GetLocalPathId();
            const auto clusters = kind == "hnsw" ? 1u : 3u;
            env.ExecuteSchemeQuery(Sprintf("ALTER TABLE `/Root/src/table` REBUILD INDEX by_term WITH (clusters=%u);", clusters));
            WaitUntil([&] {
                const auto table = env.DescribeReplicaTable();
                if (table.TableIndexesSize() != 1) {
                    return false;
                }
                const auto& index = table.GetTableIndexes(0);
                const auto& settings = kind == "hnsw" ? index.GetHnswIndexDescription().GetSettings()
                    : index.GetVectorIndexKmeansTreeDescription().GetSettings();
                return index.GetLocalPathId() != previous && index.GetState() == NKikimrSchemeOp::EIndexStateReady
                    && settings.clusters() == clusters;
            }, "rebuilt index generation");
            UNIT_ASSERT(verify("by_term", 5));
        }
        auto probe = std::make_shared<TSchemaChangeProbe>();
        ui64 generation = 0;
        {
            auto observer = env.BlockSchemaChangeCompletion(probe, NKikimrSchemeObjectEvents::TEvent::kIndexCreated);
            env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` RENAME INDEX by_term TO renamed;");
            WaitUntil([&] { return probe->CompletedTx.load() != 0; }, "rename committed before acknowledgement");
            const auto table = env.DescribeReplicaTable();
            UNIT_ASSERT_VALUES_EQUAL(table.TableIndexesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(table.GetTableIndexes(0).GetName(), "renamed");
            generation = table.GetTableIndexes(0).GetLocalPathId();
        }
        env.RebootController();

        // then
        WaitUntil([&] { return env.HasIndex("renamed", type); }, "renamed index after restart");
        NKikimrSchemeObjectEvents::TEvent duplicate;
        {
            std::lock_guard guard(probe->Lock);
            duplicate = probe->Event;
        }
        UNIT_ASSERT_VALUES_EQUAL(duplicate.GetIndexCreated().GetReplacedIndex(), "by_term");
        env.WriteEvent(duplicate);
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `after@as`;");
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "after@as"); }, "event after duplicate rename");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplicaTable().GetTableIndexes(0).GetLocalPathId(), generation);
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeReplication().TargetsSize(), 2 + parts);
        UNIT_ASSERT(verify("renamed", 5));
        env.ExecuteDataQuery("DELETE FROM `/Root/src/table` WHERE key = 5u;");
        upsert(6, match);
        WaitUntil([&] { return verify("renamed", 6); }, "new generation consumes changes");
        env.ExpectReplicaRejection("ALTER TABLE `/Root/dst/table` DROP INDEX renamed;");
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/table` DROP INDEX renamed;");
        WaitUntil([&] {
            return !env.DescribeReplicaTable().TableIndexesSize() && env.DescribeReplication().TargetsSize() == 2;
        }, "logical index and all its streams removed");
        upsert(7, other);
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 5; }, "rows after index drop");
    }

    Y_UNIT_TEST_TWIN(VectorIndexGeneration, Hnsw) {
        CheckSpecialIndex(Hnsw ? "hnsw" : "vector_kmeans_tree",
            Hnsw ? NKikimrSchemeOp::EIndexTypeGlobalHnsw : NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree, false, 2);
    }

    Y_UNIT_TEST_TWIN(FulltextIndexGeneration, Compact) {
        CheckSpecialIndex("fulltext_plain", Compact ? NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact
            : NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain, Compact, 1);
    }

    Y_UNIT_TEST_TWIN(FulltextRelevanceIndexGeneration, Compact) {
        CheckSpecialIndex("fulltext_relevance", Compact ? NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance
            : NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance, Compact, Compact ? 3 : 4);
    }

    Y_UNIT_TEST_TWIN(JsonIndexGeneration, Compact) {
        CheckSpecialIndex("json", Compact ? NKikimrSchemeOp::EIndexTypeGlobalJsonCompact
            : NKikimrSchemeOp::EIndexTypeGlobalJson, Compact, 1);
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
        auto flags = MakeCatalogFlags();
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(false);
        flags.FeatureFlags.SetEnableAsyncReplicationColumnConstraints(false);
        flags.FeatureFlags.SetEnableChangefeedsOnIndexTables(true);
        TSchemeObjectEventsEnv env(flags, false, {.NestedJob = "job"});
        env.WaitForCatalog();
        env.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/input` (
                key Uint32, value Uint32, PRIMARY KEY (key), INDEX by_value GLOBAL ON (value)
            );
        )");
        env.ExecuteDataQuery("UPSERT INTO `/Root/input` (key, value) VALUES (10u, 1u);");

        auto event = MakeEvent(1, "/Root/src/job");
        event.MutableEntity()->MutablePath()->SetPathType(NKikimrSchemeOp::EPathTypeReplication);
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
            const auto jobPath = env.DescribeSelf("/Root/dst/job");
            const auto copy = env.DescribeReplicaTable("/Root/dst/copy");
            const auto& owner = copy.GetReplicationConfig().GetOwnerPathId();
            UNIT_ASSERT_VALUES_EQUAL(owner.GetOwnerId(), jobPath.GetSchemeshardId());
            UNIT_ASSERT_VALUES_EQUAL(owner.GetLocalId(), jobPath.GetPathId());
            const auto report = env.DescribeReplication("/Root/dst/job");
            UNIT_ASSERT(report.GetState().HasStandBy());
            size_t tables = 0;
            size_t indexes = 0;
            size_t readers = 0;
            for (const auto& target : report.GetTargets()) {
                if (target.GetSrcPath() == EventsTopicPath) {
                    ++readers;
                    continue;
                }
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
            UNIT_ASSERT_VALUES_EQUAL(readers, 1);

            // A changefeed from a different generation must not bootstrap by
            // name. A subsequent real pair must still advance this reader.
            auto stale = MakeEvent(3, "/Root/input");
            stale.SetVersion(10);
            auto& path = *stale.MutableEntity()->MutablePath();
            path.SetPathType(NKikimrSchemeOp::EPathTypeTable);
            path.MutablePathId()->SetLocalId(92);
            path.SetCreateTxId(17);
            auto& change = *stale.MutableChangefeedCreated();
            change.SetName("obsolete");
            change.SetBarrierTxId(18);
            change.SetMode(NKikimrSchemeOp::ECdcStreamModeKeysOnly);
            change.SetFormat(NKikimrSchemeOp::ECdcStreamFormatJson);
            change.SetPartitioningMode(NKikimrSchemeOp::ECdcStreamPartitioningModeDirect);
            change.MutableSubscribers()->AddStreamNames("another_stream");
            env.WriteEvent(stale);
            env.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/input` ADD CHANGEFEED feed WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON');
            )");
            WaitUntil([&] { return env.FeedReady("/Root/dst/copy/feed"); }, "nested changefeed barrier");
            UNIT_ASSERT(!env.Exists("/Root/dst/copy/obsolete"));
            env.ExecuteDataQuery("UPSERT INTO `/Root/input` (key, value) VALUES (20u, 2u);");
            WaitUntil([&] { return env.CountRows("/Root/dst/copy") == 2u; }, "nested live change");
            WaitUntil([&] { return env.FeedOffset("/Root/dst/copy/feed") == 1u; }, "nested changefeed record");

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

    Y_UNIT_TEST(MappedNestedReplicationRefusesUnmarkedReplica) {
        // given
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaSync(false);
        flags.FeatureFlags.SetEnableAsyncReplicationTableOwnership(false);
        flags.FeatureFlags.SetEnableAsyncReplicationColumnConstraints(false);
        TSchemeObjectEventsEnv env(flags, false, {.NestedJob = "job"});
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/src/table` (key, value) VALUES (10u, "original"u);)");
        WaitUntil([&] { return env.CountRows("/Root/dst/table") == 1u && env.FindEventsConsumer().has_value(); }, "legacy replica");
        const auto id = env.DescribeSelf("/Root/dst/table").GetPathId();
        UNIT_ASSERT(!env.DescribeReplicaTable().GetReplicationConfig().HasOwnerPathId());
        env.ExecuteSchemeQuery("CREATE TABLE `/Root/input` (key Uint32, value Utf8, PRIMARY KEY (key));");
        env.ExecuteDataQuery(R"(UPSERT INTO `/Root/input` (key, value) VALUES (20u, "other"u);)");

        // when
        auto event = MakeEvent(1, "/Root/src/job");
        event.MutableEntity()->MutablePath()->SetPathType(NKikimrSchemeOp::EPathTypeReplication);
        event.MutableEntity()->MutablePath()->MutablePathId()->SetLocalId(91);
        auto& job = *event.MutableAsyncReplicationCreated();
        job.SetEndpoint(env.Endpoint());
        job.SetDatabase("/Root");
        job.SetSource("/Root/input");
        job.SetDestination("table");
        env.WriteEvent(event);
        env.WriteEvent(MakeGrantsAltered(2, "/Root/src", "after_conflict@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "after_conflict@as"); }, "event after nested CREATE");
        UNIT_ASSERT(env.Exists("/Root/dst/job"));
        WaitUntil([&] {
            const auto report = env.DescribeReplication("/Root/dst/job");
            const auto& error = report.GetState().GetError();
            return error.IssuesSize() && TStringBuf(error.GetIssues(0).message()).Contains("owned by another replication");
        }, "nested ownership refusal");
        UNIT_ASSERT_VALUES_EQUAL(env.DescribeSelf("/Root/dst/table").GetPathId(), id);
        UNIT_ASSERT(!env.DescribeReplicaTable().GetReplicationConfig().HasOwnerPathId());
        UNIT_ASSERT(env.CountRows("/Root/dst/table") == 1u);
    }

    Y_UNIT_TEST(NestedTableIgnoresEventsFromReplacementAtSamePath) {
        // given
        NKikimrReplication::TReplicationConfig config;
        config.SetNestedTableOnly(true);
        auto& root = *config.MutableSpecific()->AddTargets();
        root.SetSrcPath("/Root/input");
        root.SetDstPath("/Root/dst/copy");
        TReplication replication(1, TPathId(1, 1), config, "/Root");
        const auto tid = replication.AddTarget(TReplication::ETargetKind::Table,
            std::make_shared<TTargetTable::TTableConfig>(root.GetSrcPath(), root.GetDstPath()));
        auto* table = replication.FindTarget(tid);
        table->SetStreamName("nested_stream");
        table->SetStreamMetadata(true, TRowVersion(1, 1));
        replication.AddTarget(TReplication::ETargetKind::IndexTable,
            std::make_shared<TTargetIndexTable::TIndexTableConfig>("/Root/input/by_value", "/Root/dst/copy/by_value/indexImplTable", false));
        TSchemeObjectEventDispatcher dispatcher;
        const auto checkSkipped = [&](NKikimrSchemeObjectEvents::TEvent event) {
            UNIT_ASSERT(dispatcher.Decide(replication, 3, event).Action == TSchemeObjectEventDispatcher::EAction::Skip);
        };
        const auto checkPair = [&](NKikimrSchemeObjectEvents::TEvent event) {
            const auto decision = dispatcher.Decide(replication, 3, event);
            UNIT_ASSERT_C(decision.Action == TSchemeObjectEventDispatcher::EAction::Apply, decision.Error);
            UNIT_ASSERT_VALUES_EQUAL(decision.DstPath, "/Root/dst/copy");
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

        auto& source = *event.MutableEntity()->MutablePath();
        source.SetPathType(NKikimrSchemeOp::EPathTypeTable);
        source.SetCreateTxId(17);
        event.SetVersion(10);
        event.MutableTableAltered();
        checkSkipped(event);
        event.MutableTableTruncated()->SetSourceSchemaVersion(2);
        checkSkipped(event);
        event.MutableTableTruncated()->SetBarrierTxId(18);
        checkPair(event);
        source.SetPathType(NKikimrSchemeOp::EPathTypeDir);
        checkSkipped(event);
        source.SetPathType(NKikimrSchemeOp::EPathTypeTable);
        source.SetPath("/Root/input/by_value");
        checkSkipped(event);
        source.SetPath("/Root/input/child");
        checkSkipped(event);
        source.SetPath("/Root/input");
        auto& key = *event.MutablePrimaryKeyExtended();
        key.SetBarrierTxId(18);
        key.SetPreviousPrimaryKeySize(1);
        key.AddKeyColumnNames("key");
        key.AddKeyColumnNames("value");
        checkPair(event);
        auto& constraints = *event.MutableColumnConstraintsChanged();
        constraints.SetBarrierTxId(18);
        constraints.AddColumns()->SetName("value");
        checkPair(event);
        auto& index = *event.MutableIndexCreated();
        index.MutableDefinition()->SetName("by_id");
        index.MutableDefinition()->SetType(NKikimrSchemeOp::EIndexTypeGlobal);
        checkSkipped(event);
        index.SetBarrierTxId(18);
        checkPair(event);
        event.MutableIndexDropped()->SetName("by_id");
        event.MutableIndexDropped()->SetBarrierTxId(18);
        checkPair(event);
        event.MutableChangefeedCreated()->SetPartitioningMode(NKikimrSchemeOp::ECdcStreamPartitioningModeDirect);
        checkSkipped(event);
        event.MutableChangefeedCreated()->SetBarrierTxId(18);
        checkSkipped(event);
        event.MutableChangefeedCreated()->MutableSubscribers()->AddStreamNames("previous_stream");
        checkSkipped(event);
        event.MutableChangefeedCreated()->MutableSubscribers()->AddStreamNames("nested_stream");
        checkPair(event);
        event.MutableChangefeedAltered()->SetBarrierTxId(18);
        event.MutableChangefeedAltered()->MutableSubscribers()->AddStreamNames("nested_stream");
        checkPair(event);
        event.MutableChangefeedDropped()->SetBarrierTxId(18);
        event.MutableChangefeedDropped()->MutableSubscribers()->AddStreamNames("nested_stream");
        checkPair(event);
        table->SetStreamMetadata(false, TRowVersion(1, 1));
        checkSkipped(event);
    }

    Y_UNIT_TEST(MappedNestedDropIgnoresLocalJob) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, {.NestedJob = "job"});
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer().has_value(); }, "outer replication");
        env.ExecuteSchemeQuery(Sprintf(R"(
            CREATE ASYNC REPLICATION `/Root/dst/job` FOR `/Root/src/table` AS `/Root/dst/local`
            WITH (CONNECTION_STRING = "grpc://%s/?database=/Root", TOKEN = "root@builtin");
        )", env.Endpoint().c_str()));
        const auto id = env.DescribeSelf("/Root/dst/job").GetPathId();
        auto drop = MakeEvent(1, "/Root/src/job");
        drop.MutableEntity()->MutablePath()->SetPathType(NKikimrSchemeOp::EPathTypeReplication);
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
        env.ExecuteColumnQuery("UPSERT INTO `/Root/src/metrics` (id) VALUES (10ul);");

        // then
        WaitUntil([&] {
            const auto report = env.DescribeReplication();
            return AnyOf(report.GetTargets(), [](const auto& target) {
                return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                    && TStringBuf(target.GetIssues(0).message()).Contains("unavailable in GLOBAL mode");
            });
        }, "GLOBAL limitation reported");
        const TString dst = "/Root/dst/metrics";
        WaitUntil([&] { return env.CountColumnRows(dst) == 0; }, "GLOBAL creates only the column schema");
        env.ExecuteSchemeQuery("DROP TABLE `/Root/src/metrics`;");
        WaitUntil([&] { return !env.Exists(dst) && env.EventsHealthy(); }, "column table drop in GLOBAL");
    }

    Y_UNIT_TEST(ColumnSnapshotRejectsWrongGenerationBeforeWritingStoreRows) {
        // given
        auto flags = MakeFeatureFlags(true);
        flags.FeatureFlags.SetEnableColumnStore(true);
        TSchemeObjectEventsEnv env(flags, false, NTestHelpers::ERuntimeMode::Simulated);
        WaitUntil([&] { return env.Exists("/Root/dst/table") && env.FindEventsConsumer().has_value(); }, "events consumer");
        env.ExecuteSchemeQuery(R"(
            CREATE TABLESTORE `/Root/src/store27` (
                ts Timestamp NOT NULL, id Uint64 NOT NULL, body Utf8 NOT NULL, PRIMARY KEY(ts, id)
            ) WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        )");
        env.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/src/store27/left27` (
                ts Timestamp NOT NULL, id Uint64 NOT NULL, body Utf8 NOT NULL, PRIMARY KEY(ts, id)
            ) PARTITION BY HASH(ts, id) WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        )");
        const TString dst = "/Root/dst/store27/left27";
        WaitUntil([&] { return env.Exists(dst); }, "destination store table");
        const auto self = env.DescribeSelf(dst);
        const auto version = env.DescribeColumnTable(dst).GetSchema().GetVersion();
        UNIT_ASSERT(version);
        auto& runtime = env.GetRuntime();
        TBlockEvents<NKqp::TEvKqp::TEvQueryRequest> writes(runtime, [&](const auto& ev) {
            const auto& request = ev->Get()->Record.GetRequest();
            return request.GetExpectedTable().GetTableId().GetTableId() == self.GetPathId()
                && TStringBuf(request.GetQuery()).Contains("REPLACE INTO");
        });

        // when
        env.ExecuteColumnQuery(R"(
            UPSERT INTO `/Root/src/store27/left27` (ts, id, body)
            VALUES (Timestamp('2026-12-15T09:48:32Z'), 1ul, 'before-store27-left27'u);
        )");
        runtime.WaitFor("column snapshot write", [&] { return !writes.empty(); }, TDuration::Seconds(60));
        auto& request = *writes.front()->Get()->Record.MutableRequest();
        UNIT_ASSERT_VALUES_EQUAL(request.GetType(), NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
        UNIT_ASSERT(request.GetSessionId());
        UNIT_ASSERT_VALUES_EQUAL(request.GetExpectedTable().GetTableName(), dst);
        UNIT_ASSERT_VALUES_EQUAL(request.GetExpectedTable().GetTableId().GetOwnerId(), self.GetSchemeshardId());
        UNIT_ASSERT_VALUES_EQUAL(request.GetExpectedTable().GetSchemaVersion(), version);
        const auto sessionId = request.GetSessionId();
        using TSession = TEvPrivate::TEvColumnSession;
        TBlockEvents<TSession> released(runtime, [&](const auto& ev) {
            return ev->Get()->Action == TSession::EAction::Closed && ev->Get()->SessionId == sessionId;
        });
        request.MutableExpectedTable()->MutableTableId()->SetTableId(env.DescribeSelf("/Root/src/store27/left27").GetPathId());
        writes.Unblock(1);

        // then
        WaitUntil([&] {
            const auto report = env.DescribeReplication();
            return AnyOf(report.GetTargets(), [](const auto& target) {
                return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                    && TStringBuf(target.GetIssues(0).message()).Contains("Compiled query references an unexpected table");
            });
        }, "KQP rejected a stale table id");
        UNIT_ASSERT(env.CountColumnRows(dst) == 0);
        runtime.WaitFor("rejected writer session released", [&] { return !released.empty(); }, TDuration::Seconds(30));
        writes.Stop().Unblock();
        released.Stop().Unblock();
        WaitUntil([&] { return env.CountColumnRows(dst) == 1 && env.EventsHealthy(); }, "snapshot retry");
        const auto result = env.ExecuteColumnQuery(R"(
            SELECT body FROM `/Root/dst/store27/left27` WHERE ts = Timestamp('2026-12-15T09:48:32Z') AND id = 1ul;
        )");
        auto rows = result.GetResultSetParser(0);
        UNIT_ASSERT(rows.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("body").GetUtf8(), "before-store27-left27");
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
        env.ExecuteColumnQuery(R"(
            UPSERT INTO `/Root/src/metrics` (id, bucket, payload)
            VALUES (1ul, 1u, "old"u), (1ul, 2u, "remove"u);
        )");
        const TString dst = "/Root/dst/metrics";
        WaitUntil([&] { return env.CountColumnRows(dst) == 2; }, "first complete column snapshot");

        // when
        env.RebootController();
        env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/metrics` ADD COLUMN marker Uint64;");
        env.ExecuteColumnQuery(R"(
            UPSERT INTO `/Root/src/metrics` (id, bucket, payload, marker)
            VALUES (1ul, 1u, "new"u, 42ul), (2ul, 1u, NULL, 77ul);
        )");
        env.ExecuteColumnQuery("DELETE FROM `/Root/src/metrics` WHERE bucket = 2u;");

        // then
        WaitUntil([&] { return env.DescribeColumnTable(dst).GetSchema().ColumnsSize() == 4; }, "altered column schema");
        WaitUntil([&] {
            auto result = env.ExecuteColumnQuery("SELECT id, bucket, payload, marker FROM `/Root/dst/metrics` ORDER BY id, bucket;");
            NYdb::TResultSetParser rows(result.GetResultSet(0));
            return rows.TryNextRow() && rows.ColumnParser("id").GetUint64() == 1
                && rows.ColumnParser("bucket").GetUint32() == 1 && rows.ColumnParser("payload").GetOptionalUtf8() == "new"
                && rows.ColumnParser("marker").GetOptionalUint64() == 42
                && rows.TryNextRow() && rows.ColumnParser("id").GetUint64() == 2 && rows.ColumnParser("bucket").GetUint32() == 1
                && !rows.ColumnParser("payload").GetOptionalUtf8() && rows.ColumnParser("marker").GetOptionalUint64() == 77
                && !rows.TryNextRow();
        }, "changed and deleted rows after restart");
        env.ExecuteColumnQuery("DELETE FROM `/Root/src/metrics` WHERE id > 0ul;");
        WaitUntil([&] { return env.CountColumnRows(dst) == 0; }, "empty snapshot deletes previously copied rows");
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
        env.ExecuteColumnQuery(Sprintf(R"(
            REPLACE INTO `/Root/src/bulk`
            SELECT id, "%s" AS payload FROM AS_TABLE(ListMap(ListFromRange(0ul, 17000ul), ($k) -> (AsStruct($k AS id))));
        )", payload.c_str()));

        // then
        const TString dst = "/Root/dst/bulk";
        WaitUntil([&] { return env.CountColumnRows(dst) == 17000; }, "more than 10000 rows and 8 MiB");
        const auto result = env.ExecuteColumnQuery("SELECT payload FROM `/Root/dst/bulk` WHERE id = 16999ul;");
        NYdb::TResultSetParser rows(result.GetResultSet(0));
        UNIT_ASSERT(rows.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("payload").GetString(), payload);
        env.ExecuteColumnQuery("DELETE FROM `/Root/src/bulk` WHERE id >= 10ul;");
        WaitUntil([&] { return env.CountColumnRows(dst) == 10; }, "delete across multiple key ranges");
        WaitUntil([&] { return env.EventsHealthy(); }, "bulk snapshot completed");
    }

    Y_UNIT_TEST(ColumnSnapshotReleasesSessionBetweenWrites) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        using TSession = TEvPrivate::TEvColumnSession;
        TBlockEvents<TSession> released(runtime, [](const auto& ev) {
            return ev->Get()->Action == TSession::EAction::Closed;
        });
        const auto dst = env.CreateReadingsTable();
        runtime.WaitFor("initial writer session released", [&] { return !released.empty(); }, TDuration::Seconds(30));
        const auto first = released.front()->Get()->SessionId;
        UNIT_ASSERT(first);

        // when
        env.ExecuteColumnQuery("UPSERT INTO `/Root/src/readings` (id) VALUES (20ul);");
        released.Unblock(1);

        // then
        WaitUntil([&] { return env.CountColumnRows(dst) == 2 && env.EventsHealthy(); }, "resumed column snapshot");
        runtime.WaitFor("next writer session released", [&] { return !released.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_UNEQUAL(first, released.front()->Get()->SessionId);
        released.Stop().Unblock();
    }

    Y_UNIT_TEST_TWIN(ColumnSnapshotCannotDeleteAfterDone, Reboot) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto dst = env.CreateReadingsTable();

        TBlockEvents<NKqp::TEvKqp::TEvQueryRequest> writes(runtime, [](const auto& ev) {
            const auto& request = ev->Get()->Record.GetRequest();
            return request.HasExpectedTable() && request.GetType() == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY
                && TStringBuf(request.GetQuery()).Contains("DELETE FROM");
        });
        env.ExecuteColumnQuery("DELETE FROM `/Root/src/readings` WHERE id = 10ul;");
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
        UNIT_ASSERT(env.CountColumnRows(dst) == 1);
        env.ExecuteColumnQuery("UPSERT INTO `/Root/dst/readings` (id) VALUES (10ul), (20ul);");
        writes.Stop();
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(edge.NodeId()), edge, writes.front()->Release().Release()));
        const auto result = runtime.GrabEdgeEvent<NKqp::TEvKqp::TEvQueryResponse>(edge);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetYdbStatus(), Ydb::StatusIds::BAD_SESSION);
        UNIT_ASSERT(env.CountColumnRows(dst) == 2);
    }

    Y_UNIT_TEST(ColumnSnapshotChecksFeatureFlagOnRecovery) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, NTestHelpers::ERuntimeMode::Simulated);
        auto& flags = env.GetRuntime().GetAppData().FeatureFlags;
        const auto dst = env.CreateReadingsTable();

        // when
        flags.SetEnableSchemeObjectEvents(false);
        env.RebootController();
        env.ExecuteColumnQuery("DELETE FROM `/Root/src/readings` WHERE id = 10ul;");
        WaitUntil([&] {
            const auto report = env.DescribeReplication();
            return AnyOf(report.GetTargets(), [](const auto& target) {
                return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                    && TStringBuf(target.GetIssues(0).message()).Contains("disabled by EnableSchemeObjectEvents");
            });
        }, "column snapshots disabled");

        // then
        env.GetRuntime().SimulateSleep(TDuration::Seconds(3));
        UNIT_ASSERT(env.CountColumnRows(dst) == 1);
        flags.SetEnableSchemeObjectEvents(true);
        env.RebootController();
        WaitUntil([&] { return env.CountColumnRows(dst) == 0 && env.EventsHealthy(); }, "column snapshots resumed");
    }

    Y_UNIT_TEST(TruncatedColumnSnapshotCannotDeleteRows) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, NTestHelpers::ERuntimeMode::Simulated);
        const auto dst = env.CreateReadingsTable();

        // when
        {
            bool truncated = false;
            auto observer = env.TruncateColumnSnapshots(truncated);
            env.ExecuteColumnQuery("DELETE FROM `/Root/src/readings` WHERE id = 10ul;");
            WaitUntil([&] {
                const auto report = env.DescribeReplication();
                return AnyOf(report.GetTargets(), [](const auto& target) {
                    return target.GetSrcPath() == EventsTopicPath && target.IssuesSize()
                        && TStringBuf(target.GetIssues(0).message()).Contains("snapshot is truncated");
                });
            }, "truncated snapshot rejected");
            UNIT_ASSERT(truncated);
            UNIT_ASSERT(env.CountColumnRows(dst) == 1);
            env.ExecuteSchemeQuery("ALTER TABLE `/Root/src/readings` ADD COLUMN note Uint64;");
            WaitUntil([&] { return env.DescribeColumnTable(dst).GetSchema().ColumnsSize() == 2; }, "DDL despite data issue");
            UNIT_ASSERT(env.CountColumnRows(dst) == 1);
        }

        // then
        WaitUntil([&] { return env.CountColumnRows(dst) == 0 && env.EventsHealthy(); }, "recovered snapshot and cleared issue");
    }

    Y_UNIT_TEST(ColumnSnapshotSurvivesSourceRecreation) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, NTestHelpers::ERuntimeMode::Simulated);
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        const TString create = "CREATE TABLE `/Root/src/reused` (id Uint64 NOT NULL, PRIMARY KEY(id)) "
            "WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);";
        const TString dst = "/Root/dst/reused";
        env.ExecuteSchemeQuery(create);
        env.ExecuteColumnQuery("UPSERT INTO `/Root/src/reused` (id) VALUES (10ul);");
        WaitUntil([&] { return env.CountColumnRows(dst) == 1; }, "first generation");
        const auto oldId = env.DescribeSelf(dst).GetPathId();

        // when
        {
            bool truncated = false;
            auto observer = env.TruncateColumnSnapshots(truncated);
            WaitUntil([&] { return !env.EventsHealthy() && truncated; }, "old worker has a recoverable data error");
            env.ExecuteSchemeQuery("DROP TABLE `/Root/src/reused`;");
            env.ExecuteSchemeQuery(create);
            env.ExecuteColumnQuery("UPSERT INTO `/Root/src/reused` (id) VALUES (20ul), (21ul);");
            WaitUntil([&] { return env.Exists(dst) && env.DescribeSelf(dst).GetPathId() != oldId; }, "new destination generation");
        }

        // then
        WaitUntil([&] { return env.CountColumnRows(dst) == 2 && env.EventsHealthy(); }, "new worker has copied the new generation");
        auto result = env.ExecuteColumnQuery("SELECT id FROM `/Root/dst/reused` ORDER BY id;");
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
        UNIT_ASSERT(env.CountColumnRows("/Root/dst/local") == 0);
        UNIT_ASSERT_VALUES_EQUAL(env.WriteWithExpectedTable(dml, replacement), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(env.CountColumnRows("/Root/dst/local") == 1);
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

    Y_UNIT_TEST(ServiceVolumeChangesUseTheDestinationIdentityAndVersion) {
        // given
        NKikimrSchemeOp::TPathDescription dst;
        dst.MutableSelf()->SetPathId(77);
        dst.MutableBlockStoreVolumeDescription()->SetAlterVersion(4);
        dst.MutableBlockStoreVolumeDescription()->MutableVolumeConfig()->SetStorageMediaKind(1);
        dst.MutableBlockStoreVolumeDescription()->MutableVolumeConfig()->SetTabletVersion(3);
        dst.MutableBlockStoreVolumeDescription()->MutableVolumeConfig()->SetDiskId("replica-disk");
        auto event = MakeEvent(1, "/Root/src/disk");
        auto& config = *event.MutableBlockStoreVolumeAltered()->MutableConfig();
        config.SetBlockSize(4096);
        config.SetStripeSize(1);
        config.SetTabletVersion(3);
        config.SetDiskId("source-disk");
        config.SetStoragePoolName("");
        config.SetChannelProfileId(0);
        config.SetStorageMediaKind(1);
        config.AddPartitions()->SetBlockCount(65536);
        config.SetFolderId("moved");

        // when
        const auto tx = BuildServiceOperation(event, dst);

        // then
        UNIT_ASSERT_VALUES_EQUAL(tx.GetWorkingDir(), "/Root/dst");
        const auto& volume = tx.GetAlterBlockStoreVolume();
        UNIT_ASSERT_VALUES_EQUAL(volume.GetName(), "object");
        UNIT_ASSERT_VALUES_EQUAL(volume.GetPathId(), 77);
        const auto& update = volume.GetVolumeConfig();
        UNIT_ASSERT_VALUES_EQUAL(update.GetVersion(), 4);
        UNIT_ASSERT(!update.HasBlockSize());
        UNIT_ASSERT(!update.HasStripeSize());
        UNIT_ASSERT(!update.HasTabletVersion());
        UNIT_ASSERT(!update.HasDiskId());
        UNIT_ASSERT(!update.HasStoragePoolName());
        UNIT_ASSERT(!update.HasChannelProfileId());
        UNIT_ASSERT(!update.HasStorageMediaKind());
        UNIT_ASSERT_VALUES_EQUAL(update.GetPartitions(0).GetBlockCount(), 65536);
        UNIT_ASSERT_VALUES_EQUAL(update.GetFolderId(), "moved");

        // when
        auto& unassign = *event.MutableBlockStoreVolumeAssigned();
        unassign.SetAssigned(false);
        unassign.SetTokenVersion(1);
        const auto clear = BuildServiceOperation(event, dst);

        // then
        UNIT_ASSERT(!clear.GetAssignBlockStoreVolume().HasNewMountToken());
        UNIT_ASSERT(clear.GetAssignBlockStoreVolume().HasTokenVersion());
        UNIT_ASSERT_VALUES_EQUAL(clear.GetAssignBlockStoreVolume().GetTokenVersion(), 0);

        // when
        dst.MutableFileStoreDescription()->SetVersion(12);
        auto& store = *event.MutableFileStoreAltered()->MutableConfig();
        store.SetBlockSize(4096);
        store.SetBlocksCount(8192);
        const auto alter = BuildServiceOperation(event, dst);

        // then
        UNIT_ASSERT_VALUES_EQUAL(alter.GetAlterFileStore().GetPathId(), 77);
        UNIT_ASSERT_VALUES_EQUAL(alter.GetAlterFileStore().GetConfig().GetVersion(), 12);
        UNIT_ASSERT(!alter.GetAlterFileStore().GetConfig().HasBlockSize());
        UNIT_ASSERT_VALUES_EQUAL(alter.GetAlterFileStore().GetConfig().GetBlocksCount(), 8192);
    }

    Y_UNIT_TEST(ServiceObjectsRecreateLogicalPartitionsAndChannels) {
        // given
        auto event = MakeEvent(1, "/Root/src/partitions");
        auto& part = *event.MutableRtmrVolumeCreated()->AddPartitions();
        part.SetPartitionId("rtmr-partition27");
        part.SetBusKey(27);

        // when
        const auto create = BuildServiceOperation(event);

        // then
        const auto& volume = create.GetCreateRtmrVolume();
        UNIT_ASSERT_VALUES_EQUAL(volume.GetPartitionsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(volume.GetPartitions(0).GetPartitionId(), "rtmr-partition27");
        UNIT_ASSERT_VALUES_EQUAL(volume.GetPartitions(0).GetBusKey(), 27);
        UNIT_ASSERT(!volume.GetPartitions(0).HasTabletId());
        UNIT_ASSERT(!volume.HasPathId());

        // when
        auto& channel = *event.MutableBlobDepotCreated()->AddChannels();
        channel.SetStoragePoolKind("ssd");
        channel.SetCount(3);
        channel.SetChannelKind(NKikimrBlobDepot::TChannelKind::System);
        const auto depot = BuildServiceOperation(event);

        // then
        const auto& profile = depot.GetBlobDepot().GetConfig().GetChannelProfiles(0);
        UNIT_ASSERT_VALUES_EQUAL(profile.GetStoragePoolKind(), "ssd");
        UNIT_ASSERT_VALUES_EQUAL(profile.GetCount(), 3);
        UNIT_ASSERT(!profile.HasStoragePoolName());
        UNIT_ASSERT(!depot.GetBlobDepot().HasTabletId());

        // when
        auto& shards = *event.MutableTestShardSetCreated();
        shards.SetCount(2);
        shards.MutableCmdInitialize()->SetMaxDataBytes(2048);
        const auto shardSet = BuildServiceOperation(event);

        // then
        UNIT_ASSERT_VALUES_EQUAL(shardSet.GetCreateTestShardSet().GetCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(shardSet.GetCreateTestShardSet().GetCmdInitialize().GetMaxDataBytes(), 2048);
    }

    Y_UNIT_TEST(BlockStoreDropPreservesFillGeneration) {
        // given
        NKikimrSchemeOp::TPathDescription dst;
        dst.MutableSelf()->SetPathId(77);
        auto event = MakeEvent(1, "/Root/src/disk");

        for (ui64 generation : {0, 714}) {
            // when
            event.MutableBlockStoreVolumeDropped()->SetFillGeneration(generation);
            const auto tx = BuildServiceOperation(event, dst);

            // then
            UNIT_ASSERT_VALUES_EQUAL(tx.GetDrop().GetId(), 77);
            UNIT_ASSERT(tx.GetDropBlockStoreVolume().HasFillGeneration());
            UNIT_ASSERT_VALUES_EQUAL(tx.GetDropBlockStoreVolume().GetFillGeneration(), generation);
        }
    }

    Y_UNIT_TEST(MissingBlockStoreDropGenerationCannotBecomeUnconditional) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        auto event = MakeEvent(1, "/Root/src/disk");
        event.MutableBlockStoreVolumeDropped();

        // when
        env.WriteEvent(event);

        // then
        env.WaitForEventsIssue("Missing BlockStore drop fill generation");
    }

    Y_UNIT_TEST(AdoptedSolomonPartitionsRequireLocalMapping) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        auto event = MakeEvent(1, "/Root/src/adopted");
        auto& volume = *event.MutableSolomonVolumeCreated();
        volume.SetPartitionCount(2);
        volume.SetUsesAdoptedPartitions(true);

        // when
        env.WriteEvent(event);

        // then
        env.WaitForEventsIssue("Adopted Solomon partitions require a destination-local mapping");
        UNIT_ASSERT(!env.Exists("/Root/dst/adopted"));
    }

    Y_UNIT_TEST(TestShardSetRequiresLocalStorageServer) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        auto event = MakeEvent(1, "/Root/src/shards");
        auto& change = *event.MutableTestShardSetCreated();
        change.SetCount(1);
        change.SetRequiresStorageServer(true);
        change.MutableCmdInitialize()->SetMaxDataBytes(1000);

        // when
        env.WriteEvent(event);

        // then
        env.WaitForEventsIssue("TestShardSet requires a destination-local storage server");
        UNIT_ASSERT(!env.Exists("/Root/dst/shards"));
    }

    Y_UNIT_TEST_TWIN(FileStoreSchemaReplicationWithFakeTablet, GlobalConsistency) {
        using namespace NKikimrSchemeOp;
        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        // given
        TSchemeObjectEventsEnv env(MakeCatalogFlags(), GlobalConsistency,
            NTestHelpers::ERuntimeMode::Simulated, "table", WithFakeFileStore());
        auto& runtime = env.GetRuntime();
        env.WaitForCatalog();
        const TString src = "/Root/src";
        const TString dst = "/Root/dst";
        const auto initial = MakeFileStoreConfig();
        env.ModifyFileStore(src, ESchemeOpCreateFileStore, initial);
        WaitUntil([&] { return env.FileStore(dst).GetVersion() == 1; }, "replicated FileStore creation");
        const auto source = env.FileStore(src);
        const auto replica = env.FileStore(dst);
        UNIT_ASSERT(source.GetIndexTabletId() && replica.GetIndexTabletId());
        UNIT_ASSERT_UNEQUAL(source.GetIndexTabletId(), replica.GetIndexTabletId());
        UNIT_ASSERT_UNEQUAL(source.GetPathId(), replica.GetPathId());
        UNIT_ASSERT_VALUES_EQUAL(source.GetConfig().ShortDebugString(), replica.GetConfig().ShortDebugString());

        // when
        auto update = initial;
        update.ClearBlockSize();
        update.SetBlocksCount(8192);
        update.SetVersion(2);
        env.ModifyFileStore(src, ESchemeOpAlterFileStore, update, NKikimrScheme::StatusPreconditionFailed);
        update.SetVersion(1);
        update.MutableExplicitChannelProfiles()->RemoveLast();
        env.ModifyFileStore(src, ESchemeOpAlterFileStore, update, NKikimrScheme::StatusInvalidParameter);
        update.ClearExplicitChannelProfiles();
        NKikimrSchemeObjectEvents::TEvent duplicate;
        {
            ui64 alterTxId = 0;
            bool lost = false;
            bool recovered = false;
            auto observer = runtime.AddObserver<TEvService::TEvSchemeObjectEventReport>([&](const auto& ev) {
                NKikimrSchemeObjectEvents::TEvent event;
                if (event.ParseFromString(ev->Get()->Record.GetEvent()) && event.HasFileStoreAltered()
                    && event.GetEntity().GetPath().GetPath() == "/Root/src/fs")
                {
                    duplicate = std::move(event);
                }
            });
            auto proposals = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& ev) {
                const auto& record = ev->Get()->Record;
                if (!alterTxId && record.HasSchemeObjectEvent() && record.TransactionSize()
                    && record.GetTransaction(0).HasAlterFileStore())
                {
                    alterTxId = record.GetTxId();
                }
            });
            auto receipts = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](const auto& ev) {
                const auto& record = ev->Get()->Record;
                if (alterTxId && record.GetOriginalTxId() == alterTxId) {
                    UNIT_ASSERT_UNEQUAL(record.GetTxId(), alterTxId);
                    UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrScheme::StatusAccepted);
                    recovered = true;
                }
            });
            auto replies = runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletionResult>([&](auto& ev) {
                if (!recovered && alterTxId && ev->Get()->Record.GetTxId() == alterTxId) {
                    lost = true;
                    ev.Reset();
                }
            });
            env.ModifyFileStore(src, ESchemeOpAlterFileStore, update);
            runtime.WaitFor("lost FileStore resize notification", [&] { return lost; }, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL(env.FileStore(dst).GetVersion(), 2);
            UNIT_ASSERT(!recovered);
            env.RestartSchemeShardAndController();
            runtime.WaitFor("FileStore resize receipt after restart", [&] { return recovered; }, TDuration::Seconds(60));
        }
        UNIT_ASSERT(duplicate.HasFileStoreAltered());
        UNIT_ASSERT(!duplicate.GetFileStoreAltered().GetConfig().HasVersion());
        UNIT_ASSERT_VALUES_EQUAL(duplicate.GetFileStoreAltered().GetConfig().ExplicitChannelProfilesSize(), 4);
        env.WriteEvent(duplicate);
        env.ExecuteSchemeQuery("GRANT 'ydb.generic.read' ON `/Root/src/table` TO `after_fs@as`;");
        WaitUntil([&] { return env.HasAce("/Root/dst/table", "after_fs@as"); }, "event after FileStore replay");

        // then
        const auto restored = env.FileStore(dst);
        UNIT_ASSERT_VALUES_EQUAL(restored.GetIndexTabletId(), replica.GetIndexTabletId());
        UNIT_ASSERT_VALUES_EQUAL(restored.GetPathId(), replica.GetPathId());
        UNIT_ASSERT_VALUES_EQUAL(restored.GetVersion(), 2);
        UNIT_ASSERT_VALUES_EQUAL(restored.GetConfig().GetBlocksCount(), 8192);
        UNIT_ASSERT_VALUES_EQUAL(restored.GetConfig().ShortDebugString(), env.FileStore(src).GetConfig().ShortDebugString());

        // when
        update = restored.GetConfig();
        update.ClearBlockSize();
        update.AddExplicitChannelProfiles()->SetPoolKind("test");
        env.ModifyFileStore(src, ESchemeOpAlterFileStore, update);
        WaitUntil([&] { return env.FileStore(dst).GetVersion() == 3; }, "replicated FileStore channel growth");
        UNIT_ASSERT_VALUES_EQUAL(env.FileStore(dst).GetConfig().ExplicitChannelProfilesSize(), 5);
        env.ModifyFileStore(src, ESchemeOpDropFileStore);

        // then
        WaitUntil([&] { return !env.Exists("/Root/dst/fs") && env.EventsHealthy(); }, "replicated FileStore removal");
    }

    Y_UNIT_TEST_TWIN(ProtectReplacedFileStoreWithFakeTablet, Drop) {
        using namespace NKikimrSchemeOp;
        // given
        TSchemeObjectEventsEnv env(MakeCatalogFlags(), false, WithFakeFileStore());
        env.WaitForCatalog();
        const TString src = "/Root/src";
        const TString dst = "/Root/dst";
        auto config = MakeFileStoreConfig();
        env.ModifyFileStore(src, ESchemeOpCreateFileStore, config);
        WaitUntil([&] { return env.FileStore(dst).GetVersion() == 1; }, "replicated FileStore");
        const auto oldId = env.FileStore(dst).GetPathId();
        env.ModifyFileStore(dst, ESchemeOpDropFileStore);
        config.SetFileSystemId("local");
        env.ModifyFileStore(dst, ESchemeOpCreateFileStore, config);
        const auto local = env.FileStore(dst);
        UNIT_ASSERT_UNEQUAL(local.GetPathId(), oldId);

        // when
        if (Drop) {
            env.ModifyFileStore(src, ESchemeOpDropFileStore);
        } else {
            auto update = env.FileStore(src).GetConfig();
            update.ClearBlockSize();
            update.SetBlocksCount(8192);
            env.ModifyFileStore(src, ESchemeOpAlterFileStore, update);
        }

        // then
        env.WaitForEventsIssue("unowned destination path");
        UNIT_ASSERT_VALUES_EQUAL(env.FileStore(dst).ShortDebugString(), local.ShortDebugString());
    }

    Y_UNIT_TEST_TWIN(RejectIncompatibleFileStoreSnapshotWithFakeTablet, ZeroBlockSize) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true), false, WithFakeFileStore());
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        auto create = MakeEvent(1, "/Root/src/fs");
        auto config = MakeFileStoreConfig();
        create.MutableFileStoreCreated()->MutableConfig()->CopyFrom(config);
        env.WriteEvent(create);
        WaitUntil([&] { return env.FileStore("/Root/dst").GetVersion() == 1; }, "FileStore created");
        const auto initial = env.FileStore("/Root/dst");

        // when
        auto alter = MakeEvent(2, "/Root/src/fs");
        config.SetBlockSize(ZeroBlockSize ? 0 : 8192);
        config.SetBlocksCount(8192);
        alter.MutableFileStoreAltered()->MutableConfig()->CopyFrom(config);
        env.WriteEvent(alter);

        // then
        env.WaitForEventsIssue(ZeroBlockSize ? "zero block size" : "block size does not match");
        UNIT_ASSERT_VALUES_EQUAL(env.FileStore("/Root/dst").ShortDebugString(), initial.ShortDebugString());
    }

    Y_UNIT_TEST(SolomonVolumeSurvivesDuplicateAlterAndDropsByIdentity) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        const TString path = "/Root/src/volume";
        const TString dst = "/Root/dst/volume";
        auto create = MakeEvent(1, path);
        auto& volume = *create.MutableSolomonVolumeCreated();
        volume.SetPartitionCount(1);
        volume.SetUsesAdoptedPartitions(false);
        for (ui32 channel = 0; channel < 3; ++channel) {
            volume.MutableStorageConfig()->AddChannel()->SetPreferredPoolKind("test");
        }

        // when
        env.WriteEvent(create);
        WaitUntil([&] { return env.SolomonPartitionCount(dst) == 1; }, "Solomon volume created");
        auto alter = MakeEvent(2, path);
        auto& resize = *alter.MutableSolomonVolumeAltered();
        resize.SetPartitionCount(2);
        resize.MutableStorageConfig()->CopyFrom(volume.GetStorageConfig());
        env.WriteEvent(alter);
        resize.SetPartitionCount(3);
        env.WriteEvent(alter);
        env.WriteEvent(MakeGrantsAltered(3, "/Root/src", "marker@as"));

        // then
        WaitUntil([&] { return env.HasAce("/Root/dst", "marker@as"); }, "duplicate event handled");
        UNIT_ASSERT_VALUES_EQUAL(env.SolomonPartitionCount(dst), 2);

        // when
        auto drop = MakeEvent(4, path);
        drop.MutableSolomonVolumeDropped();
        env.WriteEvent(drop);

        // then
        WaitUntil([&] { return !env.Exists(dst); }, "Solomon volume removed");

        // when
        create.SetSeqNo(5);
        create.MutableEntity()->MutablePath()->MutablePathId()->SetLocalId(71);
        env.WriteEvent(create);
        WaitUntil([&] { return env.SolomonPartitionCount(dst) == 1; }, "Solomon path reused");
        drop.SetSeqNo(6);
        env.WriteEvent(drop);

        // then
        env.WaitForEventsIssue("unowned destination path");
        UNIT_ASSERT_VALUES_EQUAL(env.SolomonPartitionCount(dst), 1);
    }

    Y_UNIT_TEST(DirectBlockStoreRejectsUnnormalizedSourcePool) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        auto event = MakeEvent(1, "/Root/src/disk");
        auto& config = *event.MutableBlockStoreVolumeCreated()->MutableConfig();
        config.SetTabletVersion(3);
        config.SetStoragePoolName("source-ddisk-pool");
        config.SetBlockSize(4096);
        config.AddPartitions()->SetBlockCount(32768);

        // when
        env.WriteEvent(event);

        // then
        env.WaitForEventsIssue("Unsupported BlockStore volume configuration");
        UNIT_ASSERT(!env.Exists("/Root/dst/disk"));
    }

    Y_UNIT_TEST(BlockStoreAssignmentCannotSilentlyClearTheMountToken) {
        // given
        TSchemeObjectEventsEnv env(MakeFeatureFlags(true));
        WaitUntil([&] { return env.Exists("/Root/dst/table"); }, "destination table");
        auto event = MakeEvent(1, "/Root/src/disk");
        event.MutableBlockStoreVolumeAssigned()->SetAssigned(true);
        event.MutableBlockStoreVolumeAssigned()->SetTokenVersion(1);

        // when
        env.WriteEvent(event);

        // then
        env.WaitForEventsIssue("requires a secure mount token");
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
