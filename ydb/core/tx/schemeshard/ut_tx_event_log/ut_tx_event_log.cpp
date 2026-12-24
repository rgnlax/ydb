#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>
#include <ydb/core/tx/schemeshard/tx_event_log/model.h>
#include <ydb/core/tx/schemeshard/tx_event_log/sensitive_fields.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/tx.h>
#include <ydb/public/lib/value/value.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>
#include <util/string/printf.h>

#include <google/protobuf/message.h>
#include <google/protobuf/unknown_field_set.h>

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

NKikimrScheme::TTxEvent MakeSampleTxEvent(ui64 txId) {
    NKikimrScheme::TTxEvent event;
    event.SetTxId(txId);
    event.SetPlanStep(9100);
    event.SetCreatedAtUs(123456789);
    return event;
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

Y_UNIT_TEST_SUITE(TTxEventLogTest) {
    Y_UNIT_TEST(ShouldAssignMonotonicSeqNosAndAdvanceStartOnConfirm) {
        // given
        TTxEventLogSettings settings;
        settings.MaxEntries = 10;
        settings.MaxBatchSize = 2;
        TTxEventLog log;
        const auto first = log.RegisterTxEvent(MakeSampleTxEvent(101), settings);
        const auto second = log.RegisterTxEvent(MakeSampleTxEvent(102), settings);
        const auto third = log.RegisterTxEvent(MakeSampleTxEvent(103), settings);

        // when
        log.ConfirmSentUpTo(second->GetSeqNo(), settings);

        // then
        UNIT_ASSERT(first.has_value());
        UNIT_ASSERT(second.has_value());
        UNIT_ASSERT(third.has_value());
        UNIT_ASSERT_VALUES_EQUAL(first->GetSeqNo(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(second->GetSeqNo(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(third->GetSeqNo(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(log.GetStartSeqNo(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(log.GetEndSeqNo(), 4u);
        UNIT_ASSERT(!log.IsOverflowed());
    }

    Y_UNIT_TEST(ShouldEnterOverflowAtLimitAndReopenCleanWindow) {
        // given
        TTxEventLogSettings settings;
        settings.MaxEntries = 2;
        TTxEventLog log;
        UNIT_ASSERT(log.RegisterTxEvent(MakeSampleTxEvent(101), settings).has_value());
        UNIT_ASSERT(log.RegisterTxEvent(MakeSampleTxEvent(102), settings).has_value());

        // when
        const auto droppedOnOverflow = log.RegisterTxEvent(MakeSampleTxEvent(103), settings);
        const ui64 resumeSeqNo = log.GetEndSeqNo();
        TTxEventLog reopened = log;
        reopened.ReopenAfterOverflow();
        const auto afterReopen = reopened.RegisterTxEvent(MakeSampleTxEvent(104), settings);

        // then
        UNIT_ASSERT(!droppedOnOverflow.has_value());
        UNIT_ASSERT(log.IsOverflowed());
        UNIT_ASSERT_VALUES_EQUAL(log.GetStartSeqNo(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(log.GetEndSeqNo(), 3u);
        UNIT_ASSERT(!reopened.IsOverflowed());
        UNIT_ASSERT(afterReopen.has_value());
        UNIT_ASSERT_VALUES_EQUAL(afterReopen->GetSeqNo(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(reopened.GetStartSeqNo(), resumeSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(reopened.GetEndSeqNo(), 4u);
        UNIT_ASSERT(reopened.HasStaleEvents());
    }

    Y_UNIT_TEST(ShouldDeleteStaleEventsInBatchesUntilNoneIsLeft) {
        // given
        TTxEventLogSettings settings;
        settings.MaxBatchSize = 2;
        TTxEventLog log;
        for (ui64 txId = 101; txId <= 105; ++txId) {
            UNIT_ASSERT(log.RegisterTxEvent(MakeSampleTxEvent(txId), settings).has_value());
        }

        // when
        log.ConfirmSentUpTo(5, settings);
        const bool hasStaleAfterConfirm = log.HasStaleEvents();
        log.DeleteStaleEvents(settings.MaxBatchSize);
        const bool hasStaleAfterSecondBatch = log.HasStaleEvents();
        log.DeleteStaleEvents(settings.MaxBatchSize);

        // then
        UNIT_ASSERT(hasStaleAfterConfirm);
        UNIT_ASSERT(hasStaleAfterSecondBatch);
        UNIT_ASSERT(!log.HasStaleEvents());
        UNIT_ASSERT_VALUES_EQUAL(log.GetStartSeqNo(), 6u);
    }
}

Y_UNIT_TEST_SUITE(TTxEventSecretsTest) {
    Y_UNIT_TEST(ShouldClearMarkedFieldAndReportItsName) {
        // given
        NKikimrSchemeOp::TModifyScheme modifyScheme;
        modifyScheme.MutableCreateSecret()->SetName("secret");
        modifyScheme.MutableCreateSecret()->SetValue("value");

        // when
        const auto clearedFields = ClearTxEventSecrets(modifyScheme);

        // then
        UNIT_ASSERT_VALUES_EQUAL(clearedFields.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(clearedFields[0], "CreateSecret.Value");
        UNIT_ASSERT(!modifyScheme.GetCreateSecret().HasValue());
        UNIT_ASSERT_VALUES_EQUAL(modifyScheme.GetCreateSecret().GetName(), "secret");
    }

    Y_UNIT_TEST(ShouldNotReportEmptyMarkedField) {
        // given
        NKikimrSchemeOp::TModifyScheme modifyScheme;
        modifyScheme.MutableAssignBlockStoreVolume()->SetName("volume");
        modifyScheme.MutableAssignBlockStoreVolume()->SetNewMountToken("");

        // when
        const auto clearedFields = ClearTxEventSecrets(modifyScheme);

        // then
        UNIT_ASSERT(clearedFields.empty());
        UNIT_ASSERT(!modifyScheme.GetAssignBlockStoreVolume().HasNewMountToken());
    }

    Y_UNIT_TEST(ShouldKeepTokenSecretNameOfExternalDataSource) {
        // given
        NKikimrSchemeOp::TModifyScheme modifyScheme;
        auto& auth = *modifyScheme.MutableCreateExternalDataSource()->MutableAuth();
        auth.MutableToken()->SetTokenSecretName("token-secret");

        // when
        const auto clearedFields = ClearTxEventSecrets(modifyScheme);

        // then
        UNIT_ASSERT(clearedFields.empty());
        UNIT_ASSERT_VALUES_EQUAL(
            modifyScheme.GetCreateExternalDataSource().GetAuth().GetToken().GetTokenSecretName(), "token-secret");
    }

    Y_UNIT_TEST(ShouldClearUserTokenOfStreamingQuery) {
        // given
        NKikimrSchemeOp::TModifyScheme modifyScheme;
        auto& properties = *modifyScheme.MutableCreateStreamingQuery()->MutableProperties()->MutableProperties();
        properties["__operation_owner_user_token"] = "token";
        properties["run"] = "true";

        // when
        const auto clearedFields = ClearTxEventSecrets(modifyScheme);

        // then
        UNIT_ASSERT_VALUES_EQUAL(clearedFields.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(properties.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(properties.at("run"), "true");
    }

    Y_UNIT_TEST(ShouldDiscardUnknownFields) {
        // given
        NKikimrSchemeOp::TModifyScheme modifyScheme;
        modifyScheme.GetReflection()->MutableUnknownFields(&modifyScheme)->AddLengthDelimited(100500, "unknown");

        // when
        ClearTxEventSecrets(modifyScheme);

        // then
        UNIT_ASSERT(modifyScheme.GetReflection()->GetUnknownFields(modifyScheme).empty());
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
        const auto sender = runtime.AllocateEdgeActor();
        const auto reply = ReadTxEvents(runtime, sender, 2);

        // then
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

    Y_UNIT_TEST(ShouldNeitherRecordNorSkipWhenOperationHasNoState) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        env.TestWaitNotification(runtime, txId);

        // when
        TestModifyACL(runtime, ++txId, "/MyRoot", "Dir", TString(), "user0@builtin");

        // then
        const auto batch = ReadRecordedEvents(runtime);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT(ReadStoredRequests(runtime).empty());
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
