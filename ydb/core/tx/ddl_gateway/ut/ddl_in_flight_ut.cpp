#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/ddl_gateway/public/client.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDdlGateway {

namespace {

using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

constexpr ui64 TxId = 1000;
const TString DirectoryPath = "/MyRoot/directory";

THolder<TEvDdlGateway::TEvForwardDdl> MakeForwardMkDir() {
    NKikimrScheme::TEvModifySchemeTransaction ddl;
    ddl.SetTxId(TxId);
    ddl.SetTabletId(TTestTxConfig::SchemeShard);
    auto& modifyScheme = *ddl.AddTransaction();
    modifyScheme.SetWorkingDir("/MyRoot");
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpMkDir);
    modifyScheme.MutableMkDir()->SetName("directory");
    return MakeHolder<TEvDdlGateway::TEvForwardDdl>(TTestTxConfig::SchemeShard, std::move(ddl));
}

class TDdlInFlightStand {
public:
    TDdlInFlightStand()
        : Env(Runtime, TTestEnvOptions().EnableDdlGateway(true))
        , Owner(Runtime.AllocateEdgeActor())
    {
    }

    TActorId SendDdl(ESchemeShardConnection connection, THolder<TEvDdlGateway::TEvForwardDdl> request) {
        return Runtime.Register(CreateDdlGatewayClient(Owner, connection, std::move(request)));
    }

    TTestBasicRuntime Runtime;
    TTestEnv Env;
    const TActorId Owner;
};

}

Y_UNIT_TEST_SUITE(TDdlGatewayInFlightTest) {
    Y_UNIT_TEST(ShouldReportConnectionLostWhenGatewayRestartsAfterSchemeShardAcceptedDdl) {
        // given
        TDdlInFlightStand stand;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> results(stand.Runtime);
        const auto client = stand.SendDdl(ESchemeShardConnection::Pipe, MakeForwardMkDir());
        stand.Runtime.WaitFor("a result of SchemeShard", [&] { return !results.empty(); });

        // when
        RebootTablet(stand.Runtime, MakeDdlGatewayID(), stand.Runtime.AllocateEdgeActor());

        // then
        const auto lost = stand.Runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientDestroyed>(stand.Owner);
        UNIT_ASSERT_VALUES_EQUAL(lost->Get()->TabletId, ui64(TTestTxConfig::SchemeShard));
        UNIT_ASSERT_VALUES_EQUAL(lost->Get()->ClientId, client);
        stand.Env.TestWaitNotification(stand.Runtime, TxId);
        TestLs(stand.Runtime, DirectoryPath, false, NLs::PathExist);
    }

    Y_UNIT_TEST_TWIN(ShouldReportConnectionLostWhenSchemeShardRestarts, UsePipeCache) {
        // given
        TDdlInFlightStand stand;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> results(stand.Runtime);
        stand.SendDdl(
            UsePipeCache ? ESchemeShardConnection::PipeCache : ESchemeShardConnection::Pipe,
            MakeForwardMkDir());
        stand.Runtime.WaitFor("a result of SchemeShard", [&] { return !results.empty(); });

        // when
        RebootTablet(stand.Runtime, TTestTxConfig::SchemeShard, stand.Runtime.AllocateEdgeActor());

        // then
        if constexpr (UsePipeCache) {
            const auto lost = stand.Runtime.GrabEdgeEvent<TEvPipeCache::TEvDeliveryProblem>(stand.Owner);
            UNIT_ASSERT_VALUES_EQUAL(lost->Get()->TabletId, ui64(TTestTxConfig::SchemeShard));
        } else {
            const auto lost = stand.Runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientDestroyed>(stand.Owner);
            UNIT_ASSERT_VALUES_EQUAL(lost->Get()->TabletId, ui64(TTestTxConfig::SchemeShard));
        }
    }

    Y_UNIT_TEST(ShouldNotSendDdlWhenSchemeShardGenerationIsDifferent) {
        // given
        TDdlInFlightStand stand;
        auto request = MakeForwardMkDir();
        request->Record.SetSchemeShardGeneration(Max<ui32>());

        // when
        stand.SendDdl(ESchemeShardConnection::Pipe, std::move(request));

        // then
        stand.Runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientDestroyed>(stand.Owner);
        TestLs(stand.Runtime, DirectoryPath, false, NLs::PathNotExist);
    }

    Y_UNIT_TEST(ShouldStopForwarderWhenSenderLeaves) {
        // given
        TDdlInFlightStand stand;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> results(stand.Runtime);
        const auto client = stand.SendDdl(ESchemeShardConnection::Pipe, MakeForwardMkDir());
        stand.Runtime.WaitFor("a result of SchemeShard", [&] { return !results.empty(); });
        const auto forwarder = results.front()->Recipient;
        UNIT_ASSERT(stand.Runtime.FindActor(forwarder));

        // when
        stand.Runtime.Send(new IEventHandle(client, stand.Owner, new TEvents::TEvPoison()));

        // then
        stand.Runtime.WaitFor("the forwarder to stop", [&] { return !stand.Runtime.FindActor(forwarder); });
    }
}

}
