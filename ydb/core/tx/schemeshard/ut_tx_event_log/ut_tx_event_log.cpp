#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/tx.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/public/lib/value/value.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>
#include <util/string/printf.h>

using namespace NKikimr;
using namespace NKikimr::NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

TActorId SendReadTxEvents(
    TTestActorRuntime& runtime,
    const TActorId& sender,
    ui64 fromSeqNo,
    ui64 confirmedSeqNo = 0,
    ui64 cookie = 0,
    ui64 maxBatchSize = 0)
{
    const TActorId pipeClient = runtime.ConnectToPipe(
        TTestTxConfig::SchemeShard,
        sender,
        0,
        GetPipeConfigWithRetries());
    runtime.SendToPipe(
        pipeClient,
        sender,
        new TEvSchemeShard::TEvReadTxEvents(fromSeqNo, confirmedSeqNo, maxBatchSize),
        0,
        cookie);
    return pipeClient;
}

NKikimrScheme::TEvTxEventsBatch ReadTxEvents(
    TTestActorRuntime& runtime,
    const TActorId& sender,
    ui64 fromSeqNo,
    ui64 confirmedSeqNo = 0,
    ui64 cookie = 0,
    ui64 maxBatchSize = 0)
{
    SendReadTxEvents(runtime, sender, fromSeqNo, confirmedSeqNo, cookie, maxBatchSize);
    auto response = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxEventsBatch>(sender);
    UNIT_ASSERT_VALUES_EQUAL(response->Cookie, cookie);
    return response->Get()->Record;
}

NKikimrScheme::TEvTxEventsBatch CompleteResync(
    TTestActorRuntime& runtime,
    const TActorId& sender,
    ui64 resumeSeqNo)
{
    auto request = MakeHolder<TEvSchemeShard::TEvReadTxEvents>(resumeSeqNo, resumeSeqNo - 1);
    request->Record.SetResyncCompleted(true);
    ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.Release());
    return runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxEventsBatch>(sender)->Get()->Record;
}

NKikimrScheme::TEvTxEventResyncStarted StartResync(TTestActorRuntime& runtime, ui64 minSeqNo = 0) {
    auto request = MakeHolder<TEvSchemeShard::TEvStartTxEventResync>();
    request->Record.SetMinSeqNo(minSeqNo);
    const auto sender = runtime.AllocateEdgeActor();
    ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.Release());
    return runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxEventResyncStarted>(sender)->Get()->Record;
}

NKikimrScheme::TEvResyncTxEventsBatch ReadResync(TTestActorRuntime& runtime, ui64 resyncSeqNo, ui64 fromIndex = 0) {
    auto request = MakeHolder<TEvSchemeShard::TEvReadResyncTxEvents>();
    request->Record.SetResyncSeqNo(resyncSeqNo);
    request->Record.SetFromIndex(fromIndex);
    const auto sender = runtime.AllocateEdgeActor();
    ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.Release());
    return runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvResyncTxEventsBatch>(sender)->Get()->Record;
}

const NKikimrScheme::TTxEvent& GetResyncItem(
    const NKikimrScheme::TEvResyncTxEventsBatch& batch,
    const TString& path)
{
    for (const auto& item : batch.GetItems()) {
        if (item.GetObjects(0).GetPath() == path) {
            return item;
        }
    }
    UNIT_FAIL("No item for " << path << " in " << batch.ShortDebugString());
    return batch.GetItems(0);
}

TVector<NKikimrScheme::TTxEvent> FindResyncItems(
    const NKikimrScheme::TEvResyncTxEventsBatch& batch,
    NKikimrSchemeOp::EOperationType type)
{
    TVector<NKikimrScheme::TTxEvent> items;
    for (const auto& item : batch.GetItems()) {
        if (item.GetOperationType() == static_cast<ui32>(type)) {
            items.push_back(item);
        }
    }
    return items;
}

TString MakeReadDiffAcl(const TString& sid) {
    NACLib::TDiffACL diff;
    diff.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericRead, sid);
    return diff.SerializeAsString();
}

NKikimrScheme::TEvTxEventsBatch ReadRecordedEvents(TTestActorRuntime& runtime) {
    const auto batch = ReadTxEvents(runtime, runtime.AllocateEdgeActor(), 0);
    UNIT_ASSERT_VALUES_EQUAL(batch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
    return batch;
}

TVector<NKikimrScheme::TTxEvent> FindEvents(const NKikimrScheme::TEvTxEventsBatch& batch, ui64 txId) {
    TVector<NKikimrScheme::TTxEvent> events;
    for (const auto& event : batch.GetItems()) {
        if (event.GetTxId() == txId) {
            events.push_back(event);
        }
    }
    return events;
}

NKikimrScheme::TTxEvent GetSingleEvent(const NKikimrScheme::TEvTxEventsBatch& batch, ui64 txId) {
    const auto events = FindEvents(batch, txId);
    UNIT_ASSERT_VALUES_EQUAL_C(events.size(), 1u, batch.ShortDebugString());
    return events.front();
}

size_t CountEvents(const NKikimrScheme::TEvTxEventsBatch& batch, NKikimrSchemeOp::EOperationType type) {
    return CountIf(batch.GetItems(), [&](const auto& event) {
        return event.GetOperationType() == static_cast<ui32>(type);
    });
}

const NKikimrScheme::TTxEventObject& GetEventObject(const NKikimrScheme::TTxEvent& event, const TString& path) {
    for (const auto& object : event.GetObjects()) {
        if (object.GetPath() == path) {
            return object;
        }
    }
    UNIT_FAIL("No object " << path << " in " << event.ShortDebugString());
    return event.GetObjects(0);
}

TVector<NKikimrScheme::TTxEventRequest> ReadStoredRequests(TTestActorRuntime& runtime) {
    const auto result = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, R"(
        (
            (let range '('('TxId (Null) (Void)) '('RequestIndex (Null) (Void))))
            (let fields '('Request))
            (return (AsList (SetResult 'Result (SelectRange 'TxEventRequests range fields '()))))
        )
    )");
    const auto rows = NClient::TValue::Create(result)["Result"]["List"];
    TVector<NKikimrScheme::TTxEventRequest> requests;
    for (size_t index = 0; index < rows.Size(); ++index) {
        const TString serialized = rows[static_cast<int>(index)]["Request"];
        UNIT_ASSERT(requests.emplace_back().ParseFromString(serialized));
    }
    return requests;
}

size_t CountStoredLogRows(TTestActorRuntime& runtime) {
    const auto result = ReadLocalTableRecords(runtime, TTestTxConfig::SchemeShard, "TxEventLog", "SeqNo");
    return NClient::TValue::Create(result)["Result"]["List"].Size();
}

void CreateIndexedTable(TTestActorRuntime& runtime, ui64 txId, const TString& name) {
    TestCreateIndexedTable(runtime, txId, "/MyRoot", Sprintf(R"(
        TableDescription {
            Name: "%s"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        }
        IndexDescription {
            Name: "Idx"
            KeyColumnNames: ["value"]
        }
    )", name.c_str()));
}

void CreateTable(TTestActorRuntime& runtime, ui64 txId, const TString& parentPath, const TString& name) {
    TestCreateTable(runtime, txId, parentPath, Sprintf(R"(
        Name: "%s"
        Columns { Name: "key" Type: "Uint32" }
        Columns { Name: "value" Type: "Utf8" }
        KeyColumnNames: ["key"]
    )", name.c_str()));
}

const TString PoolsPath = "/MyRoot/.metadata/workload_manager/pools";
const TString PoolPath = PoolsPath + "/pool27";

TString MakePoolScheme(const TVector<std::pair<TString, TString>>& properties) {
    TStringBuilder scheme;
    scheme << "Name: \"pool27\" Properties {";
    for (const auto& [key, value] : properties) {
        scheme << " Properties { key: \"" << key << "\" value: \"" << value << "\" }";
    }
    return scheme << " }";
}

using TPlanBlock = TBlockEvents<TEvTxProxy::TEvProposeTransaction>;

void WaitForPlanRequest(TTestActorRuntime& runtime, const TPlanBlock& planBlock) {
    runtime.WaitFor("the operation to be sent to the coordinator", [&] {
        return !planBlock.empty();
    });
}

}

Y_UNIT_TEST_SUITE(TSchemeShardTxEventLogTest) {
    Y_UNIT_TEST(ShouldRecordNothingWhenFeatureFlagDisabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(false);
        ui64 txId = 100;

        // when
        TestMkDir(runtime, ++txId, "/MyRoot", "DirDisabled");
        env.TestWaitNotification(runtime, txId);
        const size_t storedRows = CountStoredLogRows(runtime);
        const auto sender = runtime.AllocateEdgeActor();
        const auto reply = ReadTxEvents(runtime, sender, 3);

        // then
        UNIT_ASSERT_VALUES_EQUAL(storedRows, 0u);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStartSeqNo(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetEndSeqNo(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(reply.ItemsSize(), 0u);
    }

    Y_UNIT_TEST(ShouldWakeWaitingReaderWhenResourcePoolAltered) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", ".metadata/workload_manager/pools");
        env.TestWaitNotification(runtime, txId);
        TestCreateResourcePool(runtime, ++txId, PoolsPath, MakePoolScheme({}));
        env.TestWaitNotification(runtime, txId);

        const auto reader = runtime.AllocateEdgeActor();
        const auto initialBatch = ReadTxEvents(runtime, reader, 1);
        UNIT_ASSERT_VALUES_EQUAL(initialBatch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        const ui64 tailSeqNo = initialBatch.GetEndSeqNo();
        const ui64 readCookie = 777;
        SendReadTxEvents(runtime, reader, tailSeqNo, tailSeqNo - 1, readCookie);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        // when
        TestAlterResourcePool(runtime, ++txId, PoolsPath, MakePoolScheme({{"concurrent_query_limit", "2"}}));
        env.TestWaitNotification(runtime, txId);

        // then
        const auto wokenEvent = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxEventsBatch>(reader);
        const auto& wokenBatch = wokenEvent->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(wokenEvent->Cookie, readCookie);
        UNIT_ASSERT_VALUES_EQUAL(wokenBatch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        const auto altered = GetSingleEvent(wokenBatch, txId);
        UNIT_ASSERT_VALUES_EQUAL(altered.GetSeqNo(), tailSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(wokenBatch.GetEndSeqNo(), tailSeqNo + 1);
    }

    Y_UNIT_TEST(ShouldRecordOneEventWithAllObjectsWhenIndexedTableIsCreated) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;

        // when
        CreateIndexedTable(runtime, ++txId, "Table");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto event = GetSingleEvent(ReadRecordedEvents(runtime), txId);
        UNIT_ASSERT_VALUES_EQUAL(
            event.GetOperationType(), static_cast<ui32>(NKikimrSchemeOp::ESchemeOpCreateIndexedTable));
        UNIT_ASSERT_VALUES_EQUAL(event.GetModifyScheme().GetCreateIndexedTable().GetTableDescription().GetName(), "Table");
        UNIT_ASSERT_GT(event.GetPlanStep(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(event.GetDatabase().GetPath(), "/MyRoot");
        UNIT_ASSERT(!event.GetAborted());
        UNIT_ASSERT_VALUES_EQUAL(event.ObjectsSize(), 3u);

        const auto& table = GetEventObject(event, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(table.GetTxType(), static_cast<ui32>(ETxType::TxCreateTable));
        UNIT_ASSERT_VALUES_EQUAL(table.GetPathType(), NKikimrSchemeOp::EPathTypeTable);
        UNIT_ASSERT_GT(table.GetVersion(), 0u);
        const auto& description = table.GetDescription();
        UNIT_ASSERT_VALUES_EQUAL(description.GetTable().ColumnsSize(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(description.GetTable().TableIndexesSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(description.GetTable().GetTableIndexes(0).GetName(), "Idx");
        UNIT_ASSERT(!description.HasSelf());
        UNIT_ASSERT_VALUES_EQUAL(description.TablePartitionsSize(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(description.ChildrenSize(), 0u);

        const auto& index = GetEventObject(event, "/MyRoot/Table/Idx");
        UNIT_ASSERT_VALUES_EQUAL(index.GetTxType(), static_cast<ui32>(ETxType::TxCreateTableIndex));
        UNIT_ASSERT(!index.HasDescription());
        const auto& indexImplTable = GetEventObject(event, "/MyRoot/Table/Idx/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(indexImplTable.GetParentPathType(), NKikimrSchemeOp::EPathTypeTableIndex);
        UNIT_ASSERT(!indexImplTable.HasDescription());
    }

    Y_UNIT_TEST(ShouldRecordOldAndNewPathOfEveryObjectWhenTableIsMoved) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        CreateIndexedTable(runtime, ++txId, "OldTable");
        env.TestWaitNotification(runtime, txId);

        // when
        TestMoveTable(runtime, ++txId, "/MyRoot/OldTable", "/MyRoot/NewTable");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto event = GetSingleEvent(ReadRecordedEvents(runtime), txId);
        UNIT_ASSERT_GT(event.GetPlanStep(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(event.ObjectsSize(), 3u);
        for (const TString suffix : {"", "/Idx", "/Idx/indexImplTable"}) {
            const auto& object = GetEventObject(event, "/MyRoot/NewTable" + suffix);
            UNIT_ASSERT_VALUES_EQUAL(object.GetSourcePath(), "/MyRoot/OldTable" + suffix);
            UNIT_ASSERT(object.HasSourcePathId());
        }
        UNIT_ASSERT_VALUES_EQUAL(
            GetEventObject(event, "/MyRoot/NewTable").GetDescription().GetTable().GetName(), "NewTable");
    }

    Y_UNIT_TEST(ShouldRecordDifferentObjectsWhenTableIsMovedOverAnother) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        CreateTable(runtime, ++txId, "/MyRoot", "Old");
        env.TestWaitNotification(runtime, txId);
        CreateTable(runtime, ++txId, "/MyRoot", "New");
        env.TestWaitNotification(runtime, txId);
        const ui64 oldPathId = DescribePath(runtime, "/MyRoot/Old").GetPathDescription().GetSelf().GetPathId();

        // when
        ++txId;
        AsyncSend(runtime, TTestTxConfig::SchemeShard, CombineSchemeTransactions({
            DropTableRequest(txId, "/MyRoot", "Old"),
            MoveTableRequest(txId, "/MyRoot/New", "/MyRoot/Old"),
        }));
        TestModificationResult(runtime, txId);
        env.TestWaitNotification(runtime, txId);

        // then
        const auto events = FindEvents(ReadRecordedEvents(runtime), txId);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2u);
        const auto& dropped = GetEventObject(events[0], "/MyRoot/Old");
        const auto& moved = GetEventObject(events[1], "/MyRoot/Old");
        UNIT_ASSERT_VALUES_EQUAL(dropped.GetTxType(), static_cast<ui32>(ETxType::TxDropTable));
        UNIT_ASSERT_VALUES_EQUAL(dropped.GetPathId().GetLocalId(), oldPathId);
        UNIT_ASSERT_VALUES_EQUAL(moved.GetTxType(), static_cast<ui32>(ETxType::TxMoveTable));
        UNIT_ASSERT_VALUES_UNEQUAL(moved.GetPathId().GetLocalId(), oldPathId);
        UNIT_ASSERT_VALUES_EQUAL(moved.GetSourcePath(), "/MyRoot/New");
        UNIT_ASSERT(!events[0].GetAborted());
        UNIT_ASSERT(!events[1].GetAborted());
    }

    Y_UNIT_TEST(ShouldRecordPathWithoutDescriptionWhenTableIsDropped) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        CreateIndexedTable(runtime, ++txId, "Table");
        env.TestWaitNotification(runtime, txId);

        // when
        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto event = GetSingleEvent(ReadRecordedEvents(runtime), txId);
        UNIT_ASSERT(!event.GetAborted());
        UNIT_ASSERT_VALUES_EQUAL(event.ObjectsSize(), 3u);
        for (const TString path : {"/MyRoot/Table", "/MyRoot/Table/Idx", "/MyRoot/Table/Idx/indexImplTable"}) {
            const auto& object = GetEventObject(event, path);
            UNIT_ASSERT(!object.HasDescription());
            UNIT_ASSERT(!object.HasVersion());
        }
    }

    Y_UNIT_TEST(ShouldMarkServiceTableWithoutDescriptionWhenBackupCopyIsCreatedAndDropped) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        CreateTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        // when
        TestConsistentCopyTables(runtime, ++txId, "/", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table"
                DstPath: "/MyRoot/Copy"
                IsBackup: true
            }
        )");
        const ui64 copyTxId = txId;
        env.TestWaitNotification(runtime, copyTxId);
        TestDropTable(runtime, ++txId, "/MyRoot", "Copy");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto batch = ReadRecordedEvents(runtime);
        const auto copied = GetSingleEvent(batch, copyTxId);
        const auto dropped = GetSingleEvent(batch, txId);
        for (const auto& event : {copied, dropped}) {
            const auto& copy = GetEventObject(event, "/MyRoot/Copy");
            UNIT_ASSERT(copy.GetIsServiceTable());
            UNIT_ASSERT(!copy.HasDescription());
        }
    }

    Y_UNIT_TEST(ShouldMarkServiceTableWhenReadOnlyReplicaIsCreatedAndDropped) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;

        // when
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Replica"
            Columns { Name: "key" Type: "Uint64" }
            KeyColumnNames: ["key"]
            ReplicationConfig {
                Mode: REPLICATION_MODE_READ_ONLY
                ConsistencyLevel: CONSISTENCY_LEVEL_ROW
            }
        )");
        const ui64 createTxId = txId;
        env.TestWaitNotification(runtime, createTxId);
        TestDropTable(runtime, ++txId, "/MyRoot", "Replica");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto batch = ReadRecordedEvents(runtime);
        for (const auto& event : {GetSingleEvent(batch, createTxId), GetSingleEvent(batch, txId)}) {
            const auto& replica = GetEventObject(event, "/MyRoot/Replica");
            UNIT_ASSERT(replica.GetIsServiceTable());
            UNIT_ASSERT(!replica.HasDescription());
        }
    }

    Y_UNIT_TEST(ShouldNotMarkServiceTableWhenUserTableIsDropped) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        CreateTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        // when
        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto dropped = GetSingleEvent(ReadRecordedEvents(runtime), txId);
        UNIT_ASSERT(!GetEventObject(dropped, "/MyRoot/Table").GetIsServiceTable());
    }

    Y_UNIT_TEST(ShouldMarkServiceObjectWhenReplicatedTopicIsCreatedAndDropped) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;

        // when
        TestCreatePQGroup(runtime, ++txId, "/MyRoot", R"(
            Name: "Replica"
            TotalGroupCount: 1
            PartitionPerTablet: 1
            PQTabletConfig {
                PartitionConfig { LifetimeSeconds: 10 }
                ReplicationSourceConsumer: "replication"
            }
        )");
        const ui64 createTxId = txId;
        env.TestWaitNotification(runtime, createTxId);
        TestDropPQGroup(runtime, ++txId, "/MyRoot", "Replica");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto batch = ReadRecordedEvents(runtime);
        UNIT_ASSERT(GetEventObject(GetSingleEvent(batch, createTxId), "/MyRoot/Replica").GetIsServiceObject());
        UNIT_ASSERT(GetEventObject(GetSingleEvent(batch, txId), "/MyRoot/Replica").GetIsServiceObject());
    }

    Y_UNIT_TEST(ShouldRecordTypeOfIndexWhenIndexIsDropped) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        CreateIndexedTable(runtime, ++txId, "Table");
        const ui64 createTxId = txId;
        env.TestWaitNotification(runtime, createTxId);

        // when
        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            IndexName: "Idx"
        )");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto batch = ReadRecordedEvents(runtime);
        const auto created = GetSingleEvent(batch, createTxId);
        const auto dropped = GetSingleEvent(batch, txId);
        UNIT_ASSERT(GetEventObject(created, "/MyRoot/Table/Idx").GetIndexType() == NKikimrSchemeOp::EIndexTypeGlobal);
        UNIT_ASSERT(GetEventObject(dropped, "/MyRoot/Table/Idx").HasIndexType());
        UNIT_ASSERT(GetEventObject(dropped, "/MyRoot/Table/Idx").GetIndexType() == NKikimrSchemeOp::EIndexTypeGlobal);
    }

    Y_UNIT_TEST(ShouldMarkServiceStreamWhenItBelongsToReplication) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true));
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        CreateTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        // when
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
              Name: "Service"
              Mode: ECdcStreamModeUpdate
              Format: ECdcStreamFormatJson
              UserAttributes { Key: "__async_replication" Value: "{\"id\":\"id\", \"path\":\"path\"}" }
            }
        )");
        const ui64 serviceTxId = txId;
        env.TestWaitNotification(runtime, serviceTxId);
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription { Name: "User" Mode: ECdcStreamModeUpdate Format: ECdcStreamFormatJson }
        )");
        const ui64 userTxId = txId;
        env.TestWaitNotification(runtime, userTxId);

        // then
        const auto batch = ReadRecordedEvents(runtime);
        const auto service = GetSingleEvent(batch, serviceTxId);
        const auto user = GetSingleEvent(batch, userTxId);
        UNIT_ASSERT(GetEventObject(service, "/MyRoot/Table/Service").GetIsServiceStream());
        UNIT_ASSERT(!GetEventObject(user, "/MyRoot/Table/User").GetIsServiceStream());
        UNIT_ASSERT_VALUES_EQUAL(
            GetEventObject(user, "/MyRoot/Table").GetDescription().GetTable().CdcStreamsSize(), 2u);
    }

    Y_UNIT_TEST(ShouldKeepOnlyNewValuesInRequestWhenResourcePoolIsAltered) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", ".metadata/workload_manager/pools");
        env.TestWaitNotification(runtime, txId);
        TestCreateResourcePool(
            runtime, ++txId, PoolsPath, MakePoolScheme({{"concurrent_query_limit", "5"}, {"queue_size", "100"}}));
        env.TestWaitNotification(runtime, txId);

        // when
        TestAlterResourcePool(runtime, ++txId, PoolsPath, MakePoolScheme({{"concurrent_query_limit", "2"}}));
        env.TestWaitNotification(runtime, txId);

        // then
        const auto event = GetSingleEvent(ReadRecordedEvents(runtime), txId);
        UNIT_ASSERT_GT(event.GetPlanStep(), 0u);
        const auto& requested = event.GetModifyScheme().GetCreateResourcePool().GetProperties().GetProperties();
        UNIT_ASSERT_VALUES_EQUAL(requested.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(requested.at("concurrent_query_limit"), "2");
        const auto& described = GetEventObject(event, PoolPath)
            .GetDescription().GetResourcePoolDescription().GetProperties().GetProperties();
        UNIT_ASSERT_VALUES_EQUAL(described.at("concurrent_query_limit"), "2");
        UNIT_ASSERT_VALUES_EQUAL(described.at("queue_size"), "100");
    }

    Y_UNIT_TEST(ShouldRecordPlanStepWhenTableIsAltered) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        CreateTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        // when
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "extra" Type: "Utf8" }
        )");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto event = GetSingleEvent(ReadRecordedEvents(runtime), txId);
        UNIT_ASSERT_GT(event.GetPlanStep(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(event.GetModifyScheme().GetAlterTable().ColumnsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(
            GetEventObject(event, "/MyRoot/Table").GetDescription().GetTable().ColumnsSize(), 3u);
    }

    Y_UNIT_TEST(ShouldRecordOneFinishingEventWhenIndexIsAdded) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        CreateTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        // when
        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "Idx", {"value"});
        env.TestWaitNotification(runtime, txId);

        // then
        const auto batch = ReadRecordedEvents(runtime);
        UNIT_ASSERT_VALUES_EQUAL(CountEvents(batch, NKikimrSchemeOp::ESchemeOpApplyIndexBuild), 1u);
        UNIT_ASSERT_VALUES_EQUAL(CountEvents(batch, NKikimrSchemeOp::ESchemeOpCreateLock), 0u);
        UNIT_ASSERT_VALUES_EQUAL(CountEvents(batch, NKikimrSchemeOp::ESchemeOpDropLock), 0u);
        const auto applied = FindIf(batch.GetItems(), [](const auto& event) {
            return event.GetOperationType() == static_cast<ui32>(NKikimrSchemeOp::ESchemeOpApplyIndexBuild);
        });
        const auto& description = GetEventObject(*applied, "/MyRoot/Table").GetDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(description.TableIndexesSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(description.GetTableIndexes(0).GetName(), "Idx");
    }

    Y_UNIT_TEST(ShouldNeitherRecordNorSkipWhenPartitionIsSplit) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        CreateTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);
        const auto before = ReadRecordedEvents(runtime);

        // when
        TestSplitTable(runtime, ++txId, "/MyRoot/Table", Sprintf(R"(
            SourceTabletId: %lu
            SplitBoundary {
                KeyPrefix {
                    Tuple { Optional { Uint32: 100 } }
                }
            }
        )", TTestTxConfig::FakeHiveTablets));
        env.TestWaitNotification(runtime, txId);

        // then
        const auto after = ReadRecordedEvents(runtime);
        UNIT_ASSERT_VALUES_EQUAL(after.GetEndSeqNo(), before.GetEndSeqNo());
        UNIT_ASSERT_VALUES_EQUAL(after.ItemsSize(), before.ItemsSize());
    }

    Y_UNIT_TEST(ShouldRecordOwnerAndFullListWhenPermissionsAreModified) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        env.TestWaitNotification(runtime, txId);
        TestModifyACL(runtime, ++txId, "/MyRoot", "Dir", MakeReadDiffAcl("first@builtin"), TString());

        // when
        TestModifyACL(runtime, ++txId, "/MyRoot", "Dir", MakeReadDiffAcl("second@builtin"), "owner@builtin");

        // then
        const auto event = GetSingleEvent(ReadRecordedEvents(runtime), txId);
        UNIT_ASSERT_VALUES_EQUAL(event.GetOperationType(), static_cast<ui32>(NKikimrSchemeOp::ESchemeOpModifyACL));
        UNIT_ASSERT_VALUES_EQUAL(event.GetDatabase().GetPath(), "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(event.ObjectsSize(), 1u);
        const auto& object = GetEventObject(event, "/MyRoot/Dir");
        UNIT_ASSERT_VALUES_EQUAL(object.GetOwner(), "owner@builtin");
        NACLib::TACL acl(object.GetACL());
        UNIT_ASSERT(acl.HasAccess("first@builtin"));
        UNIT_ASSERT(acl.HasAccess("second@builtin"));
        UNIT_ASSERT(!object.HasDescription());
        UNIT_ASSERT(ReadStoredRequests(runtime).empty());
    }

    Y_UNIT_TEST(ShouldRecordGrantsOfTableWhenTheyAreGivenBeforeItIsCreated) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TPlanBlock planBlock(runtime);
        CreateTable(runtime, ++txId, "/MyRoot", "Table");
        const ui64 createTxId = txId;
        WaitForPlanRequest(runtime, planBlock);

        // when
        TestModifyACL(runtime, ++txId, "/MyRoot", "Table", MakeReadDiffAcl("user0@builtin"), "owner@builtin");
        planBlock.Stop().Unblock();
        env.TestWaitNotification(runtime, createTxId);

        // then
        const auto batch = ReadRecordedEvents(runtime);
        UNIT_ASSERT_LT(GetSingleEvent(batch, txId).GetSeqNo(), GetSingleEvent(batch, createTxId).GetSeqNo());
        const auto created = GetSingleEvent(batch, createTxId);
        const auto& table = GetEventObject(created, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(table.GetOwner(), "owner@builtin");
        UNIT_ASSERT(NACLib::TACL(table.GetACL()).HasAccess("user0@builtin"));
    }

    Y_UNIT_TEST(ShouldRecordPermissionsWhenAnotherRequestOfMessageIsAborted) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        TestMkDir(runtime, ++txId, "/MyRoot", "Other");
        env.TestWaitNotification(runtime, {txId - 1, txId});
        const ui64 dirPathId = DescribePath(runtime, "/MyRoot/Dir").GetPathDescription().GetSelf().GetPathId();
        TPlanBlock planBlock(runtime);
        const ui64 combinedTxId = ++txId;
        auto* permissions = new TEvSchemeShard::TEvModifySchemeTransaction(combinedTxId, TTestTxConfig::SchemeShard);
        auto& modifyAcl = *permissions->Record.AddTransaction();
        modifyAcl.SetWorkingDir("/MyRoot");
        modifyAcl.SetOperationType(NKikimrSchemeOp::ESchemeOpModifyACL);
        modifyAcl.MutableModifyACL()->SetName("Other");
        modifyAcl.MutableModifyACL()->SetNewOwner("owner@builtin");
        AsyncSend(runtime, TTestTxConfig::SchemeShard, CombineSchemeTransactions({
            CreateTableRequest(combinedTxId, "/MyRoot/Dir",
                R"(Name: "Table" Columns { Name: "key" Type: "Uint32" } KeyColumnNames: ["key"])"),
            permissions,
        }));
        TestModificationResult(runtime, combinedTxId, NKikimrScheme::StatusSuccess);
        WaitForPlanRequest(runtime, planBlock);
        planBlock.Stop();

        // when
        TestForceDropUnsafe(runtime, ++txId, dirPathId);
        env.TestWaitNotification(runtime, {combinedTxId, txId});

        // then
        const auto events = FindEvents(ReadRecordedEvents(runtime), combinedTxId);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2u);
        UNIT_ASSERT(events[0].GetAborted());
        UNIT_ASSERT(!events[1].GetAborted());
        UNIT_ASSERT_VALUES_EQUAL(GetEventObject(events[1], "/MyRoot/Other").GetOwner(), "owner@builtin");
    }

    Y_UNIT_TEST(ShouldNeitherRecordNorSkipWhenPermissionsAreRejected) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        env.TestWaitNotification(runtime, txId);

        // when
        TestModifyACL(
            runtime, ++txId, "/MyRoot", "Missing", TString(), "owner@builtin", NKikimrScheme::StatusPathDoesNotExist);

        // then
        UNIT_ASSERT_VALUES_EQUAL(ReadRecordedEvents(runtime).ItemsSize(), 1u);
        UNIT_ASSERT(ReadStoredRequests(runtime).empty());
    }

    Y_UNIT_TEST(ShouldRequireResyncWhenPermissionsAreModifiedWhileLogIsDisabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        env.TestWaitNotification(runtime, txId);

        // when
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(false);
        TestModifyACL(runtime, ++txId, "/MyRoot", "Dir", TString(), "owner@builtin");

        // then
        const auto reply = ReadTxEvents(runtime, runtime.AllocateEdgeActor(), 0);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }

    Y_UNIT_TEST(ShouldRecordDatabaseWithoutPasswordWhenUserIsCreated) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        const TString password = MakeTestPasswordHashes("password").HashedPassword;

        // when
        CreateAlterLoginCreateUser(runtime, ++txId, "/MyRoot", "alice", password);

        // then
        const auto event = GetSingleEvent(ReadRecordedEvents(runtime), txId);
        UNIT_ASSERT_VALUES_EQUAL(event.GetModifyScheme().GetAlterLogin().GetCreateUser().GetUser(), "alice");
        UNIT_ASSERT_VALUES_EQUAL(event.GetDatabase().GetPath(), "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(event.ObjectsSize(), 1u);
        GetEventObject(event, "/MyRoot");
        UNIT_ASSERT(!event.SerializeAsString().Contains(password));
        UNIT_ASSERT_VALUES_EQUAL(event.ClearedFieldsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(event.GetClearedFields(0), "AlterLogin.CreateUser.HashedPassword");
    }

    Y_UNIT_TEST(ShouldRecordEventForEveryRequestWhenMessageHasSeveral) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        const TString columns = R"(Columns { Name: "key" Type: "Uint32" } KeyColumnNames: ["key"])";

        // when
        ++txId;
        AsyncSend(runtime, TTestTxConfig::SchemeShard, CombineSchemeTransactions({
            CreateTableRequest(txId, "/MyRoot", R"(Name: "first/Table1" )" + columns),
            CreateTableRequest(txId, "/MyRoot", R"(Name: "second/Table2" )" + columns),
        }));
        TestModificationResult(runtime, txId);
        env.TestWaitNotification(runtime, txId);

        // then
        const auto events = FindEvents(ReadRecordedEvents(runtime), txId);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(events[0].ObjectsSize(), 2u);
        UNIT_ASSERT(GetEventObject(events[0], "/MyRoot/first").HasDescription());
        UNIT_ASSERT(GetEventObject(events[0], "/MyRoot/first/Table1").GetDescription().HasTable());
        UNIT_ASSERT_VALUES_EQUAL(events[1].ObjectsSize(), 2u);
        UNIT_ASSERT(GetEventObject(events[1], "/MyRoot/second").HasDescription());
        UNIT_ASSERT(GetEventObject(events[1], "/MyRoot/second/Table2").GetDescription().HasTable());
    }

    Y_UNIT_TEST(ShouldKeepRequestWhenSchemeShardRestartsDuringOperation) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TPlanBlock planBlock(runtime);
        CreateIndexedTable(runtime, ++txId, "Table");
        WaitForPlanRequest(runtime, planBlock);
        UNIT_ASSERT_VALUES_EQUAL(ReadStoredRequests(runtime).size(), 1u);
        planBlock.Stop();

        // when
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.TestWaitNotification(runtime, txId);

        // then
        const auto event = GetSingleEvent(ReadRecordedEvents(runtime), txId);
        UNIT_ASSERT_VALUES_EQUAL(event.GetModifyScheme().GetCreateIndexedTable().GetTableDescription().GetName(), "Table");
        UNIT_ASSERT_VALUES_EQUAL(event.ObjectsSize(), 3u);
        UNIT_ASSERT(ReadStoredRequests(runtime).empty());
    }

    Y_UNIT_TEST(ShouldRecordOperationOnceWhenSchemeShardRestartsAtAnyStep) {
        TTestWithReboots t;
        t.Run([&](TTestActorRuntime& runtime, bool& activeZone) {
            // given
            runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);

            // when
            AsyncMkDir(runtime, ++t.TxId, "/MyRoot", "Dir");
            t.TestEnv->TestWaitNotification(runtime, t.TxId);

            // then
            TInactiveZone inactive(activeZone);
            const auto event = GetSingleEvent(ReadRecordedEvents(runtime), t.TxId);
            UNIT_ASSERT_VALUES_EQUAL(event.GetModifyScheme().GetMkDir().GetName(), "Dir");
            UNIT_ASSERT_GT(event.GetPlanStep(), 0u);
            UNIT_ASSERT(ReadStoredRequests(runtime).empty());
        });
    }

    Y_UNIT_TEST(ShouldNotSaveRequestWhenOperationIsRejected) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;

        // when
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["absent"]
        )", {NKikimrScheme::StatusSchemeError});

        // then
        UNIT_ASSERT(ReadStoredRequests(runtime).empty());
        UNIT_ASSERT_VALUES_EQUAL(CountStoredLogRows(runtime), 0u);
    }

    Y_UNIT_TEST(ShouldWriteNothingWhenLogHasNeverBeenEnabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(false);
        ui64 txId = 100;
        TPlanBlock planBlock(runtime);

        // when
        CreateIndexedTable(runtime, ++txId, "Table");
        WaitForPlanRequest(runtime, planBlock);
        const auto requestsInFlight = ReadStoredRequests(runtime);
        planBlock.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        // then
        UNIT_ASSERT(requestsInFlight.empty());
        UNIT_ASSERT_VALUES_EQUAL(CountStoredLogRows(runtime), 0u);
    }

    Y_UNIT_TEST(ShouldNotStoreSecretWhenSecretIsCreated) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        const TString value = "plain-secret-value";
        TPlanBlock planBlock(runtime);

        // when
        TestCreateSecret(runtime, ++txId, "/MyRoot", Sprintf(R"(Name: "secret" Value: "%s")", value.c_str()));
        WaitForPlanRequest(runtime, planBlock);
        const auto requests = ReadStoredRequests(runtime);
        planBlock.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        // then
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1u);
        UNIT_ASSERT(!requests[0].SerializeAsString().Contains(value));
        const auto event = GetSingleEvent(ReadRecordedEvents(runtime), txId);
        UNIT_ASSERT(!event.SerializeAsString().Contains(value));
        UNIT_ASSERT_VALUES_EQUAL(event.ClearedFieldsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(event.GetClearedFields(0), "CreateSecret.Value");
        UNIT_ASSERT_VALUES_EQUAL(event.GetModifyScheme().GetCreateSecret().GetName(), "secret");
    }

    Y_UNIT_TEST(ShouldRequireResyncWhenOperationWasAcceptedBeforeLogIsEnabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(false);
        ui64 txId = 100;
        TPlanBlock planBlock(runtime);
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        WaitForPlanRequest(runtime, planBlock);

        // when
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        planBlock.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        // then
        const auto reply = ReadTxEvents(runtime, runtime.AllocateEdgeActor(), 0);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }

    Y_UNIT_TEST(ShouldNotSaveRequestWhenMessageIsRepeated) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(false);
        ui64 txId = 100;
        TPlanBlock planBlock(runtime);
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        WaitForPlanRequest(runtime, planBlock);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);

        // when
        TestMkDir(runtime, txId, "/MyRoot", "Dir");

        // then
        UNIT_ASSERT(ReadStoredRequests(runtime).empty());
        planBlock.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);
        const auto reply = ReadTxEvents(runtime, runtime.AllocateEdgeActor(), 0);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }

    Y_UNIT_TEST(ShouldDeleteOrphanedRequestAndRequireResyncWhenSchemeShardStarts) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, R"(
            (
                (let key '('('TxId (Uint64 '999)) '('RequestIndex (Uint32 '0))))
                (let update '('('Request (String '""))))
                (return (AsList (UpdateRow 'TxEventRequests key update)))
            )
        )");
        UNIT_ASSERT_VALUES_EQUAL(ReadStoredRequests(runtime).size(), 1u);

        // when
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        // then
        UNIT_ASSERT(ReadStoredRequests(runtime).empty());
        const auto reply = ReadTxEvents(runtime, runtime.AllocateEdgeActor(), 0);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }

    Y_UNIT_TEST(ShouldRequireResyncWhenPreviousGenerationDidNotKeepLog) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        env.TestWaitNotification(runtime, txId);
        const auto recorded = ReadRecordedEvents(runtime);
        LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, R"(
            (
                (let key '('('SeqNo (Uint64 '0))))
                (let update '('('Generation (Uint64 '0))))
                (return (AsList (UpdateRow 'TxEventLog key update)))
            )
        )");

        // when
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        // then
        UNIT_ASSERT_VALUES_EQUAL(recorded.ItemsSize(), 1u);
        const auto reply = ReadTxEvents(runtime, runtime.AllocateEdgeActor(), 0);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }

    Y_UNIT_TEST(ShouldMarkEventAbortedWhenDirectoryIsForceDroppedDuringCreateTable) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        env.TestWaitNotification(runtime, txId);
        const ui64 dirPathId = DescribePath(runtime, "/MyRoot/Dir").GetPathDescription().GetSelf().GetPathId();
        TPlanBlock planBlock(runtime);
        CreateTable(runtime, ++txId, "/MyRoot/Dir", "Table");
        const ui64 createTxId = txId;
        WaitForPlanRequest(runtime, planBlock);
        planBlock.Stop();

        // when
        TestForceDropUnsafe(runtime, ++txId, dirPathId);
        env.TestWaitNotification(runtime, {createTxId, txId});

        // then
        const auto batch = ReadRecordedEvents(runtime);
        const auto created = GetSingleEvent(batch, createTxId);
        UNIT_ASSERT(created.GetAborted());
        UNIT_ASSERT(!GetEventObject(created, "/MyRoot/Dir/Table").HasDescription());
        UNIT_ASSERT(!GetSingleEvent(batch, txId).GetAborted());
    }

    Y_UNIT_TEST(ShouldAcceptOperationAndRequireResyncWhenRequestDoesNotFitCommit) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TControlWrapper maxCommitRedoMB;
        TControlBoard::RegisterSharedControl(maxCommitRedoMB, runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        maxCommitRedoMB.Reset(200, 1, 4096);
        maxCommitRedoMB = 2;
        TPlanBlock planBlock(runtime);

        // when
        TestCreateView(runtime, ++txId, "/MyRoot", Sprintf(
            R"(Name: "View" QueryText: "%s")", TString(600 * 1024, 'x').c_str()));
        WaitForPlanRequest(runtime, planBlock);
        const auto requests = ReadStoredRequests(runtime);
        planBlock.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        // then
        UNIT_ASSERT(requests.empty());
        TestLs(runtime, "/MyRoot/View", false, NLs::PathExist);
        const auto reply = ReadTxEvents(runtime, runtime.AllocateEdgeActor(), 0);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }

    Y_UNIT_TEST(ShouldRequireResyncWhenEventIsLargerThanLimit) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TPlanBlock planBlock(runtime);
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        WaitForPlanRequest(runtime, planBlock);
        UNIT_ASSERT_VALUES_EQUAL(ReadStoredRequests(runtime).size(), 1u);

        // when
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogMaxEventBytes);
        planBlock.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        // then
        TestLs(runtime, "/MyRoot/Dir", false, NLs::PathExist);
        const auto reply = ReadTxEvents(runtime, runtime.AllocateEdgeActor(), 0);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }

    Y_UNIT_TEST(ShouldReturnAtLeastOneEventWhenBatchBytesAreExceeded) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogMaxBatchBytes);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "First");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Second");
        env.TestWaitNotification(runtime, txId);

        // when
        const auto first = ReadTxEvents(runtime, runtime.AllocateEdgeActor(), 1);
        const auto second = ReadTxEvents(runtime, runtime.AllocateEdgeActor(), 2, 1);

        // then
        UNIT_ASSERT_VALUES_EQUAL(first.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(first.GetItems(0).GetSeqNo(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(second.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(second.GetItems(0).GetSeqNo(), 2u);
    }

    Y_UNIT_TEST(ShouldSurviveRebootAndRequireResyncAfterConfirmOrFutureCursor) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "PersistDir");
        env.TestWaitNotification(runtime, txId);
        const ui64 dirTxId = txId;

        // when
        const auto sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        const auto beforeConfirm = ReadTxEvents(runtime, sender, 1);
        UNIT_ASSERT_VALUES_EQUAL(beforeConfirm.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        const ui64 endSeqNo = beforeConfirm.GetEndSeqNo();

        SendReadTxEvents(runtime, sender, endSeqNo, endSeqNo - 1);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        const auto staleReply = ReadTxEvents(runtime, sender, 1);
        const auto futureReply = ReadTxEvents(runtime, sender, endSeqNo + 10);

        // then
        GetEventObject(GetSingleEvent(beforeConfirm, dirTxId), "/MyRoot/PersistDir");
        UNIT_ASSERT_VALUES_EQUAL(staleReply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(staleReply.GetStartSeqNo(), endSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(staleReply.GetEndSeqNo(), endSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(futureReply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(futureReply.GetEndSeqNo(), endSeqNo);
    }

    Y_UNIT_TEST(ShouldEnterOverflowAndResumeRecordingOnResyncRead) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        TControlBoard::SetValue(2, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogMaxEntries);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "Ov1");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Ov2");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Ov3");
        env.TestWaitNotification(runtime, txId);

        // when
        const auto reader = runtime.AllocateEdgeActor();
        const auto resyncReply = ReadTxEvents(runtime, reader, 1);
        const ui64 resumeSeqNo = resyncReply.GetEndSeqNo();

        TestMkDir(runtime, ++txId, "/MyRoot", "AfterResume");
        env.TestWaitNotification(runtime, txId);
        const auto resumedBatch = CompleteResync(runtime, reader, resumeSeqNo);

        // then
        UNIT_ASSERT_VALUES_EQUAL(resyncReply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(resyncReply.GetStartSeqNo(), resumeSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(resumedBatch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(GetSingleEvent(resumedBatch, txId).GetSeqNo(), resumeSeqNo);
    }

    Y_UNIT_TEST(ShouldKeepCountingUnconfirmedBytesWhenSchemeShardRestarts) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir1");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir2");
        env.TestWaitNotification(runtime, txId);
        const auto recorded = ReadRecordedEvents(runtime);
        const ui64 eventBytes = recorded.GetItems(0).ByteSizeLong();
        TControlBoard::SetValue(
            eventBytes * 5 / 2, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogMaxBytes);
        const auto reader = runtime.AllocateEdgeActor();
        ReadTxEvents(runtime, reader, 2, 1);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, reader);

        // when
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir3");
        env.TestWaitNotification(runtime, txId);
        const auto afterThird = ReadTxEvents(runtime, reader, 0);
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir4");
        env.TestWaitNotification(runtime, txId);
        const auto afterFourth = ReadTxEvents(runtime, reader, 0);

        // then
        UNIT_ASSERT_VALUES_EQUAL(recorded.ItemsSize(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(afterThird.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(afterThird.ItemsSize(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(afterFourth.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }

    Y_UNIT_TEST(ShouldContinueFromFirstUnconfirmedWhenCursorIsEmpty) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Confirmed");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Unconfirmed");
        env.TestWaitNotification(runtime, txId);
        const auto reader = runtime.AllocateEdgeActor();
        ReadTxEvents(runtime, reader, 2, 1);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, reader);

        // when
        const auto batch = ReadTxEvents(runtime, reader, 0);

        // then
        UNIT_ASSERT_VALUES_EQUAL(batch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetSeqNo(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetObjects(0).GetPath(), "/MyRoot/Unconfirmed");
    }

    Y_UNIT_TEST(ShouldRequireResyncAgainWhenReaderRestartsBeforeFinishingIt) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogMaxEntries);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Recorded");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Lost");
        env.TestWaitNotification(runtime, txId);
        const auto reader = runtime.AllocateEdgeActor();
        const auto firstReply = ReadTxEvents(runtime, reader, 0);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, reader);

        // when
        const auto replyAfterRestart = ReadTxEvents(runtime, reader, 0);

        // then
        UNIT_ASSERT_VALUES_EQUAL(firstReply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(replyAfterRestart.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(replyAfterRestart.GetEndSeqNo(), firstReply.GetEndSeqNo());
    }

    Y_UNIT_TEST(ShouldRequireResyncWhenExplicitCursorDoesNotReportItCompleted) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogMaxEntries);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Recorded");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Lost");
        env.TestWaitNotification(runtime, txId);
        const auto reader = runtime.AllocateEdgeActor();
        ReadTxEvents(runtime, reader, 2, 1);

        // when
        const auto repeatedReply = ReadTxEvents(runtime, reader, 2, 1);

        // then
        UNIT_ASSERT_VALUES_EQUAL(repeatedReply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }

    Y_UNIT_TEST(ShouldRequireResyncWhenOperationsPassedWhileLogWasDisabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& featureFlags = runtime.GetAppData().FeatureFlags;
        featureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Before");
        env.TestWaitNotification(runtime, txId);
        featureFlags.SetEnableSchemeShardTxEventLog(false);
        TestMkDir(runtime, ++txId, "/MyRoot", "Unrecorded");
        env.TestWaitNotification(runtime, txId);
        featureFlags.SetEnableSchemeShardTxEventLog(true);

        // when
        const auto reply = ReadTxEvents(runtime, runtime.AllocateEdgeActor(), 0);

        // then
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }

    Y_UNIT_TEST(ShouldRequireResyncAgainWhenOperationIsSkippedDuringResync) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& featureFlags = runtime.GetAppData().FeatureFlags;
        featureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Before");
        env.TestWaitNotification(runtime, txId);
        featureFlags.SetEnableSchemeShardTxEventLog(false);
        TestMkDir(runtime, ++txId, "/MyRoot", "SkippedBeforeResync");
        env.TestWaitNotification(runtime, txId);
        const auto reader = runtime.AllocateEdgeActor();
        const ui64 resumeSeqNo = ReadTxEvents(runtime, reader, 0).GetEndSeqNo();
        TestMkDir(runtime, ++txId, "/MyRoot", "SkippedDuringResync");
        env.TestWaitNotification(runtime, txId);

        // when
        const auto reply = CompleteResync(runtime, reader, resumeSeqNo);

        // then
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_GT(reply.GetEndSeqNo(), resumeSeqNo);
    }

    Y_UNIT_TEST(ShouldTellWaitingReaderToResyncWhenOperationIsSkipped) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& featureFlags = runtime.GetAppData().FeatureFlags;
        featureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        const auto reader = runtime.AllocateEdgeActor();
        SendReadTxEvents(runtime, reader, 0);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        // when
        featureFlags.SetEnableSchemeShardTxEventLog(false);
        TestMkDir(runtime, ++txId, "/MyRoot", "Skipped");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto reply = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxEventsBatch>(reader);
        UNIT_ASSERT_VALUES_EQUAL(
            reply->Get()->Record.GetStatus(),
            NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.ItemsSize(), 0u);
    }

    Y_UNIT_TEST(ShouldAnswerReplacedReaderWhenAnotherOneStartsWaiting) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        const auto oldReader = runtime.AllocateEdgeActor();
        SendReadTxEvents(runtime, oldReader, 0);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        // when
        SendReadTxEvents(runtime, runtime.AllocateEdgeActor(), 0);

        // then
        const auto reply = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxEventsBatch>(oldReader);
        UNIT_ASSERT_VALUES_EQUAL(
            reply->Get()->Record.GetStatus(),
            NKikimrScheme::TEvTxEventsBatch::STATUS_OVERLOADED);
    }

    Y_UNIT_TEST(ShouldContinueFromFirstUnconfirmedWhenResyncIsFinished) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogMaxEntries);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Recorded");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Lost");
        env.TestWaitNotification(runtime, txId);
        const auto reader = runtime.AllocateEdgeActor();
        const ui64 resumeSeqNo = ReadTxEvents(runtime, reader, 0).GetEndSeqNo();
        TestMkDir(runtime, ++txId, "/MyRoot", "DuringResync");
        env.TestWaitNotification(runtime, txId);
        CompleteResync(runtime, reader, resumeSeqNo);

        // when
        const auto batch = ReadTxEvents(runtime, reader, 0);

        // then
        UNIT_ASSERT_VALUES_EQUAL(batch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetObjects(0).GetPath(), "/MyRoot/DuringResync");
    }

    Y_UNIT_TEST(ShouldReturnObjectsAsCreatedAndContinueLogWhenResyncIsStarted) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        env.TestWaitNotification(runtime, txId);
        CreateIndexedTable(runtime, ++txId, "Table");
        env.TestWaitNotification(runtime, txId);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);

        // when
        const auto started = StartResync(runtime);
        TestMkDir(runtime, ++txId, "/MyRoot", "Later");
        env.TestWaitNotification(runtime, txId);
        const auto batch = ReadResync(runtime, started.GetResyncSeqNo());
        const auto next = CompleteResync(runtime, runtime.AllocateEdgeActor(), started.GetNextSeqNo());

        // then
        UNIT_ASSERT_VALUES_EQUAL(started.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(started.GetDatabase().GetPath(), "/MyRoot");
        UNIT_ASSERT(batch.GetFinished());
        const auto& directory = GetResyncItem(batch, "/MyRoot/Dir");
        UNIT_ASSERT_VALUES_EQUAL(directory.GetOperationType(), static_cast<ui32>(NKikimrSchemeOp::ESchemeOpMkDir));
        const auto& table = GetResyncItem(batch, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(table.ObjectsSize(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(table.GetObjects(0).GetDescription().GetTable().ColumnsSize(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(table.GetObjects(1).GetPath(), "/MyRoot/Table/Idx");
        UNIT_ASSERT_VALUES_EQUAL(next.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        GetEventObject(GetSingleEvent(next, txId), "/MyRoot/Later");
    }

    Y_UNIT_TEST(ShouldReturnPermissionsUsersAndGroupsWhenResyncIsStarted) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        const TString password = MakeTestPasswordHashes("password").HashedPassword;
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        env.TestWaitNotification(runtime, txId);
        CreateAlterLoginCreateUser(runtime, ++txId, "/MyRoot", "alice", password);
        CreateAlterLoginCreateGroup(runtime, ++txId, "/MyRoot", "readers");
        AlterLoginAddGroupMembership(runtime, ++txId, "/MyRoot", "alice", "readers");
        TestModifyACL(runtime, ++txId, "/MyRoot", "Dir", MakeReadDiffAcl("alice"), "owner@builtin");
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);

        // when
        const auto started = StartResync(runtime);
        CreateAlterLoginCreateUser(runtime, ++txId, "/MyRoot", "later", password);
        const auto batch = ReadResync(runtime, started.GetResyncSeqNo());
        const auto log = CompleteResync(runtime, runtime.AllocateEdgeActor(), started.GetNextSeqNo());

        // then
        const auto logins = FindResyncItems(batch, NKikimrSchemeOp::ESchemeOpAlterLogin);
        const auto findLogin = [&](auto&& predicate) {
            const size_t index = FindIndexIf(logins, [&](const auto& item) {
                return predicate(item.GetModifyScheme().GetAlterLogin());
            });
            return index != NPOS ? index : logins.size();
        };
        const size_t user = findLogin([](const auto& login) { return login.GetCreateUser().GetUser() == "alice"; });
        const size_t group = findLogin([](const auto& login) { return login.GetCreateGroup().GetGroup() == "readers"; });
        const size_t member = findLogin([](const auto& login) {
            return login.GetAddGroupMembership().GetMember() == "alice"
                && login.GetAddGroupMembership().GetGroup() == "readers";
        });
        const size_t later = findLogin([](const auto& login) { return login.GetCreateUser().GetUser() == "later"; });
        UNIT_ASSERT_LT(member, logins.size());
        UNIT_ASSERT_LT(user, member);
        UNIT_ASSERT_LT(group, member);
        UNIT_ASSERT_VALUES_EQUAL(later, logins.size());
        UNIT_ASSERT(!batch.SerializeAsString().Contains(password));

        const auto permissions = FindResyncItems(batch, NKikimrSchemeOp::ESchemeOpModifyACL);
        UNIT_ASSERT_VALUES_EQUAL(permissions.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(permissions[0].GetObjects(0).GetPath(), "/MyRoot");
        UNIT_ASSERT(permissions[0].GetObjects(0).HasOwner());
        const auto directories = FindResyncItems(batch, NKikimrSchemeOp::ESchemeOpMkDir);
        const auto* directory = FindIfPtr(directories, [](const auto& item) {
            return item.GetObjects(0).GetPath() == "/MyRoot/Dir";
        });
        UNIT_ASSERT(directory);
        UNIT_ASSERT_VALUES_EQUAL(directory->GetObjects(0).GetOwner(), "owner@builtin");
        UNIT_ASSERT(NACLib::TACL(directory->GetObjects(0).GetACL()).HasAccess("alice"));
        UNIT_ASSERT_VALUES_EQUAL(
            GetSingleEvent(log, txId).GetModifyScheme().GetAlterLogin().GetCreateUser().GetUser(), "later");
    }

    Y_UNIT_TEST(ShouldReportVanishedWhenObjectIsDroppedDuringResync) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        CreateTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);
        const ui64 pathId = DescribePath(runtime, "/MyRoot/Table").GetPathDescription().GetSelf().GetPathId();
        const auto started = StartResync(runtime);

        // when
        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);
        const auto batch = ReadResync(runtime, started.GetResyncSeqNo());

        // then
        const bool isVanished = AnyOf(batch.GetVanished(), [&](const auto& vanished) {
            return vanished.GetPathId().GetLocalId() == pathId;
        });
        UNIT_ASSERT_C(isVanished, batch.ShortDebugString());
    }

    Y_UNIT_TEST(ShouldLeaveMovedTableToLogWhenResyncStartsDuringMove) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        CreateTable(runtime, ++txId, "/MyRoot", "Old");
        env.TestWaitNotification(runtime, txId);
        const ui64 oldPathId = DescribePath(runtime, "/MyRoot/Old").GetPathDescription().GetSelf().GetPathId();
        TBlockEvents<TEvDataShard::TEvSchemaChanged> schemaChanged(runtime);
        TestMoveTable(runtime, ++txId, "/MyRoot/Old", "/MyRoot/New");
        runtime.WaitFor("the move to be applied on the shard", [&] { return !schemaChanged.empty(); });

        // when
        const auto started = StartResync(runtime);
        schemaChanged.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);
        const auto batch = ReadResync(runtime, started.GetResyncSeqNo());
        const auto log = CompleteResync(runtime, runtime.AllocateEdgeActor(), started.GetNextSeqNo());

        // then
        const bool isOldVanished = AnyOf(batch.GetVanished(), [&](const auto& vanished) {
            return vanished.GetPathId().GetLocalId() == oldPathId;
        });
        const bool isNewListed = AnyOf(batch.GetItems(), [](const auto& item) {
            return item.GetObjects(0).GetPath() == "/MyRoot/New";
        });
        UNIT_ASSERT_C(isOldVanished, batch.ShortDebugString());
        UNIT_ASSERT_C(!isNewListed, batch.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(
            GetEventObject(GetSingleEvent(log, txId), "/MyRoot/New").GetSourcePath(), "/MyRoot/Old");
    }

    Y_UNIT_TEST(ShouldStopResyncWhenLogSkipsOperationDuringIt) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        const auto started = StartResync(runtime);
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogMaxEventBytes);

        // when
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        env.TestWaitNotification(runtime, txId);
        const auto batch = ReadResync(runtime, started.GetResyncSeqNo());

        // then
        UNIT_ASSERT_VALUES_EQUAL(batch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }

    Y_UNIT_TEST(ShouldContinueLogAfterMinSeqNoWhenItIsBehindTopic) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;

        // when
        const auto started = StartResync(runtime, 57);
        TestMkDir(runtime, ++txId, "/MyRoot", "Later");
        env.TestWaitNotification(runtime, txId);
        const auto log = CompleteResync(runtime, runtime.AllocateEdgeActor(), started.GetNextSeqNo());

        // then
        UNIT_ASSERT_VALUES_EQUAL(started.GetResyncSeqNo(), 57u);
        UNIT_ASSERT_VALUES_EQUAL(started.GetNextSeqNo(), 58u);
        UNIT_ASSERT_VALUES_EQUAL(GetSingleEvent(log, txId).GetSeqNo(), 58u);
    }

    Y_UNIT_TEST(ShouldRequireNewResyncWhenSchemeShardRestartsDuringIt) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        const auto started = StartResync(runtime);

        // when
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        const auto lost = ReadResync(runtime, started.GetResyncSeqNo());
        const auto log = ReadTxEvents(runtime, runtime.AllocateEdgeActor(), 0);
        const auto restarted = StartResync(runtime);

        // then
        UNIT_ASSERT_VALUES_EQUAL(lost.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(log.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_GT(restarted.GetResyncSeqNo(), started.GetResyncSeqNo());
    }

    Y_UNIT_TEST(ShouldThrottleAndPauseReadsViaIcbControls) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "ThrottleDir1");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "ThrottleDir2");
        env.TestWaitNotification(runtime, txId);

        const auto reader = runtime.AllocateEdgeActor();

        // when
        TControlBoard::SetValue(0, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogReadEnabled);
        const auto pausedReply = ReadTxEvents(runtime, reader, 1);

        TControlBoard::SetValue(1, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogReadEnabled);
        TControlBoard::SetValue(5000, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogReadIntervalDelayMs);
        const auto firstBatch = ReadTxEvents(runtime, reader, 1, 0, 0, 1);
        const auto throttledReply = ReadTxEvents(runtime, reader, 2, 1, 0, 1);

        // then
        UNIT_ASSERT_VALUES_EQUAL(pausedReply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OVERLOADED);
        UNIT_ASSERT_VALUES_EQUAL(firstBatch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(firstBatch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(throttledReply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OVERLOADED);
        UNIT_ASSERT_GT(throttledReply.GetRetryAfterMs(), 0u);
    }

    Y_UNIT_TEST(ShouldClearWaitingReaderWhenTabletPipeDisconnects) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;

        const auto reader = runtime.AllocateEdgeActor();
        const TActorId pipeClient = SendReadTxEvents(runtime, reader, 1, 0, 42);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        // when
        runtime.ClosePipe(pipeClient, reader, 0);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        TestMkDir(runtime, ++txId, "/MyRoot", "AfterPipeClose");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto unexpectedBatch = runtime.GrabEdgeEvent<TEvSchemeShard::TEvTxEventsBatch>(
            reader,
            TDuration::MilliSeconds(200));
        UNIT_ASSERT(!unexpectedBatch);
    }
}
