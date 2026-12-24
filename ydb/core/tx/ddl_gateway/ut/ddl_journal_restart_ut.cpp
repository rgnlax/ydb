#include <ydb/core/base/tabletid.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/ddl_gateway/public/client.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDdlGateway {

namespace {

using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

class TDdlJournalStand {
public:
    TDdlJournalStand()
        : Env(Runtime, TTestEnvOptions().EnableDdlGateway(true))
        , Owner(Runtime.AllocateEdgeActor())
    {
        Runtime.GetAppData().DdlGatewayConfig.SetJournalDatabase("/MyRoot");
        RebootGateway();
    }

    void RebootGateway() {
        RebootTablet(Runtime, MakeDdlGatewayID(), Runtime.AllocateEdgeActor());
    }

    void SendMkDir(ui64 txId, const TString& name) {
        NKikimrScheme::TEvModifySchemeTransaction ddl;
        ddl.SetTxId(txId);
        ddl.SetTabletId(TTestTxConfig::SchemeShard);
        auto& modifyScheme = *ddl.AddTransaction();
        modifyScheme.SetWorkingDir("/MyRoot");
        modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpMkDir);
        modifyScheme.MutableMkDir()->SetName(name);
        Runtime.Register(CreateDdlGatewayClient(
            Owner,
            ESchemeShardConnection::Pipe,
            MakeHolder<TEvDdlGateway::TEvForwardDdl>(TTestTxConfig::SchemeShard, std::move(ddl))));
    }

    NKikimrScheme::TEvTxEventsBatch ReadTxEvents(ui64 fromSeqNo) {
        const auto reader = Runtime.AllocateEdgeActor();
        ForwardToTablet(Runtime, MakeDdlGatewayID(), reader, new TEvSchemeShard::TEvReadTxEvents(fromSeqNo));
        return Runtime.GrabEdgeEvent<TEvSchemeShard::TEvTxEventsBatch>(reader)->Get()->Record;
    }

    TTestBasicRuntime Runtime;
    TTestEnv Env;
    const TActorId Owner;
};

}

Y_UNIT_TEST_SUITE(TDdlGatewayJournalRestartTest) {
    Y_UNIT_TEST(ShouldRecordDdlOnceWhenGatewayRestartsBeforeOutcomeIsSaved) {
        // given
        TDdlJournalStand stand;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> results(stand.Runtime);
        stand.SendMkDir(1000, "applied");
        stand.Runtime.WaitFor("a result of SchemeShard", [&] { return !results.empty(); });

        // when
        stand.RebootGateway();
        results.Stop();

        // then
        const auto batch = stand.ReadTxEvents(1);
        UNIT_ASSERT(batch.GetStatus() == NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetTxId(), 1000u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetObjects(0).GetPath(), "/MyRoot/applied");
    }

    Y_UNIT_TEST(ShouldNotRecordDdlWhenGatewayRestartsBeforeSendingIt) {
        // given
        TDdlJournalStand stand;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> requests(stand.Runtime);
        stand.SendMkDir(1000, "lost");
        stand.Runtime.WaitFor("a request to SchemeShard", [&] { return !requests.empty(); });

        // when
        stand.RebootGateway();
        requests.clear();
        requests.Stop();
        stand.SendMkDir(1001, "applied");

        // then
        const auto batch = stand.ReadTxEvents(1);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetTxId(), 1001u);
    }

    Y_UNIT_TEST(ShouldNotRecordDdlWhenSchemeShardRejectsIt) {
        // given
        TDdlJournalStand stand;
        stand.SendMkDir(1000, "existing");
        stand.ReadTxEvents(1);

        // when
        stand.SendMkDir(1001, "existing");
        stand.SendMkDir(1002, "another");

        // then
        const auto batch = stand.ReadTxEvents(2);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetTxId(), 1002u);
    }
}

}
