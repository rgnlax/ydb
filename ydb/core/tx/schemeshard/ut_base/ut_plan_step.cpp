#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/public/lib/value/value.h>

#include <util/string/printf.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

ui64 ReadPlanStep(TTestActorRuntime& runtime, ui64 txId) {
    const auto result = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
        (
            (let key '('('TxId (Uint64 '%lu)) '('TxPartId (Uint32 '0))))
            (let select '('PlanStep))
            (return (AsList (SetResult 'Result (SelectRow 'TxInFlightV2 key select))))
        )
    )", txId));
    const auto row = NClient::TValue::Create(result)["Result"];
    UNIT_ASSERT_C(row.HaveValue(), "Operation " << txId << " is not in flight");
    const auto planStep = row["PlanStep"];
    return planStep.HaveValue() ? static_cast<ui64>(planStep) : 0;
}

ui64 WaitForPlanStep(TTestActorRuntime& runtime, ui64 txId) {
    for (size_t attempt = 0; attempt < 100; ++attempt) {
        if (const ui64 planStep = ReadPlanStep(runtime, txId); planStep > 0) {
            return planStep;
        }
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
    }
    return 0;
}

}

Y_UNIT_TEST_SUITE(TSchemeShardPlanStepTest) {
    Y_UNIT_TEST(ShouldPersistPlanStepWhenCreateTableIsPlanned) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        TBlockEvents<TEvDataShard::TEvSchemaChanged> schemaChanged(runtime);

        // when
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "table"
            Columns { Name: "key" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        runtime.WaitFor("the table to be created on its shard", [&] { return !schemaChanged.empty(); });

        // then
        UNIT_ASSERT_GT(WaitForPlanStep(runtime, txId), 0u);
        schemaChanged.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(ShouldPersistPlanStepWhenAlterTableIsPlanned) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "table"
            Columns { Name: "key" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TBlockEvents<TEvDataShard::TEvSchemaChanged> schemaChanged(runtime);

        // when
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "table"
            Columns { Name: "value" Type: "Utf8" }
        )");
        runtime.WaitFor("the table to be altered on its shard", [&] { return !schemaChanged.empty(); });

        // then
        UNIT_ASSERT_GT(WaitForPlanStep(runtime, txId), 0u);
        schemaChanged.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);
    }
}
