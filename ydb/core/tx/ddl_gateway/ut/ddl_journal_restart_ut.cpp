#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_journal_events.h>
#include <ydb/core/tx/ddl_gateway/public/client.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>

namespace NKikimr::NDdlGateway {

namespace {

using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

constexpr size_t MaxAttempts = 100;

class TDdlJournalStand {
public:
    TDdlJournalStand()
        : Env(Runtime, TTestEnvOptions().EnableDdlGateway(true))
        , Owner(Runtime.AllocateEdgeActor())
    {
    }

    void SetJournalDatabases(const TVector<TString>& databases) {
        for (const auto& database : databases) {
            Runtime.GetAppData().DdlGatewayConfig.AddJournalDatabases(database);
        }
        RebootGateway();
    }

    ui64 CreateDatabase(ui64 txId, const TString& name) {
        TestCreateExtSubDomain(Runtime, txId, "/MyRoot", TStringBuilder() << "Name: \"" << name << "\"");
        Env.TestWaitNotification(Runtime, txId);
        TestAlterExtSubDomain(Runtime, txId + 1, "/MyRoot", TStringBuilder() << "Name: \"" << name << "\"" << R"(
            ExternalSchemeShard: true
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
            StoragePools {
                Name: "pool-1"
                Kind: "pool-kind-1"
            }
        )");
        Env.TestWaitNotification(Runtime, txId + 1);
        ui64 schemeShardId = 0;
        TestDescribeResult(DescribePath(Runtime, "/MyRoot/" + name), {NLs::ExtractTenantSchemeshard(&schemeShardId)});
        return schemeShardId;
    }

    void CreateLegacyDatabase(ui64 txId) {
        TestCreateSubDomain(Runtime, txId, "/MyRoot", R"(
            Name: "legacy"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
        )");
        Env.TestWaitNotification(Runtime, txId);
    }

    void RebootGateway() {
        RebootTablet(Runtime, MakeDdlGatewayID(), Runtime.AllocateEdgeActor());
    }

    void SendMkDir(
        ui64 txId,
        const TString& name,
        const TString& workingDir = "/MyRoot",
        ui64 schemeShardId = TTestTxConfig::SchemeShard)
    {
        NKikimrScheme::TEvModifySchemeTransaction ddl;
        ddl.SetTxId(txId);
        ddl.SetTabletId(schemeShardId);
        auto& modifyScheme = *ddl.AddTransaction();
        modifyScheme.SetWorkingDir(workingDir);
        modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpMkDir);
        modifyScheme.MutableMkDir()->SetName(name);
        Runtime.Register(CreateDdlGatewayClient(
            Owner,
            ESchemeShardConnection::Pipe,
            MakeHolder<TEvDdlGateway::TEvForwardDdl>(schemeShardId, std::move(ddl))));
    }

    void WaitMkDirReply() {
        UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvSchemeShard::TEvModifySchemeTransactionResult>(
            Owner, TDuration::Seconds(60)));
    }

    void WaitMkDirRejected() {
        UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientDestroyed>(Owner, TDuration::Seconds(60)));
    }

    NKikimrScheme::TEvTxEventsBatch ReadTxEvents(ui64 fromSeqNo, const TString& database = "/MyRoot") {
        for (size_t attempt = 0; attempt < MaxAttempts; ++attempt) {
            const auto batch = TryReadTxEvents(fromSeqNo, database);
            if (batch.GetStatus() != NKikimrScheme::TEvTxEventsBatch::STATUS_OVERLOADED) {
                return batch;
            }
            Env.SimulateSleep(Runtime, TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("The journal of " << database << " is not opened");
        return {};
    }

    void WaitForReadStatus(const TString& database, NKikimrScheme::TEvTxEventsBatch::EStatus status) {
        for (size_t attempt = 0; attempt < MaxAttempts; ++attempt) {
            if (TryReadTxEvents(1, database).GetStatus() == status) {
                return;
            }
            Env.SimulateSleep(Runtime, TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("A read of " << database << " does not return "
            << NKikimrScheme::TEvTxEventsBatch::EStatus_Name(status));
    }

    void WaitForTxId(const TString& database, ui64 txId) {
        for (ui64 fromSeqNo = 1;;) {
            const auto batch = ReadTxEvents(fromSeqNo, database);
            UNIT_ASSERT(batch.GetStatus() == NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
            for (const auto& txEvent : batch.GetItems()) {
                if (txEvent.GetTxId() == txId) {
                    return;
                }
                fromSeqNo = txEvent.GetSeqNo() + 1;
            }
        }
    }

    NKikimrScheme::TEvTxEventsBatch TryReadTxEvents(ui64 fromSeqNo, const TString& database) {
        auto request = MakeHolder<TEvSchemeShard::TEvReadTxEvents>(fromSeqNo);
        request->Record.SetDatabase(database);
        const auto reader = Runtime.AllocateEdgeActor();
        ForwardToTablet(Runtime, MakeDdlGatewayID(), reader, request.Release());
        const auto batch = Runtime.GrabEdgeEvent<TEvSchemeShard::TEvTxEventsBatch>(reader, TDuration::Seconds(60));
        UNIT_ASSERT_C(batch, "No answer to a read of " << database << " from " << fromSeqNo);
        return batch->Get()->Record;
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
        stand.SetJournalDatabases({"/MyRoot"});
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
        stand.SetJournalDatabases({"/MyRoot"});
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

    Y_UNIT_TEST(ShouldRejectDdlWhenGatewayRestartsBeforeSavingIntent) {
        // given
        TDdlJournalStand stand;
        stand.SetJournalDatabases({"/MyRoot"});
        TBlockEvents<TEvDdlJournal::TEvSaveIntent> intents(stand.Runtime);
        stand.SendMkDir(1000, "rejected");
        stand.Runtime.WaitFor("an intent", [&] { return !intents.empty(); });

        // when
        stand.RebootGateway();
        intents.Stop().Unblock();

        // then
        stand.WaitMkDirRejected();
        TestDescribeResult(DescribePath(stand.Runtime, "/MyRoot/rejected"), {NLs::PathNotExist});
        stand.SendMkDir(1001, "applied");
        const auto batch = stand.ReadTxEvents(1);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetTxId(), 1001u);
    }

    Y_UNIT_TEST(ShouldRecordDdlOnceWhenGatewayRestartsBeforeEventIsSaved) {
        // given
        TDdlJournalStand stand;
        stand.SetJournalDatabases({"/MyRoot"});
        TBlockEvents<TEvDdlJournal::TEvDdlFinished> outcomes(stand.Runtime);
        stand.SendMkDir(1000, "applied");
        stand.WaitMkDirReply();
        stand.Runtime.WaitFor("an outcome", [&] { return !outcomes.empty(); });

        // when
        stand.RebootGateway();
        outcomes.Stop().Unblock();

        // then
        const auto batch = stand.ReadTxEvents(1);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetTxId(), 1000u);
    }

    Y_UNIT_TEST(ShouldNotRecordDdlAgainWhenGatewayRestartsAfterEventIsSaved) {
        // given
        TDdlJournalStand stand;
        stand.SetJournalDatabases({"/MyRoot"});
        stand.SendMkDir(1000, "applied");
        stand.WaitMkDirReply();
        stand.ReadTxEvents(1);

        // when
        stand.RebootGateway();
        stand.SendMkDir(1001, "applied");
        stand.WaitMkDirReply();

        // then
        const auto batch = stand.ReadTxEvents(1);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetTxId(), 1000u);
    }

    Y_UNIT_TEST(ShouldNotRecordDdlWhenSchemeShardRejectsIt) {
        // given
        TDdlJournalStand stand;
        stand.SetJournalDatabases({"/MyRoot"});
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

    Y_UNIT_TEST(ShouldKeepEventsApartWhenTwoDatabasesAreRecorded) {
        // given
        TDdlJournalStand stand;
        const ui64 schemeShardId = stand.CreateDatabase(100, "USER_0");
        stand.SetJournalDatabases({"/MyRoot", "/MyRoot/USER_0"});

        // when
        stand.SendMkDir(1000, "root_directory");
        stand.SendMkDir(1001, "directory", "/MyRoot/USER_0", schemeShardId);

        // then
        const auto rootBatch = stand.ReadTxEvents(1);
        UNIT_ASSERT_VALUES_EQUAL(rootBatch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(rootBatch.GetItems(0).GetTxId(), 1000u);
        const auto batch = stand.ReadTxEvents(1, "/MyRoot/USER_0");
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetTxId(), 1001u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetDatabase().GetPath(), "/MyRoot/USER_0");
    }

    Y_UNIT_TEST(ShouldNotRecordDdlOfDatabaseWithoutJournal) {
        // given
        TDdlJournalStand stand;
        const ui64 schemeShardId = stand.CreateDatabase(100, "USER_0");
        stand.SetJournalDatabases({"/MyRoot"});

        // when
        stand.SendMkDir(1000, "directory", "/MyRoot/USER_0", schemeShardId);
        stand.SendMkDir(1001, "root_directory");

        // then
        const auto batch = stand.ReadTxEvents(1);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetTxId(), 1001u);
    }

    Y_UNIT_TEST(ShouldRecordDdlWhenAnswerToSearchIsLost) {
        // given
        TDdlJournalStand stand;
        TBlockEvents<TEvTxProxySchemeCache::TEvNavigateKeySet> searches(stand.Runtime);
        stand.SetJournalDatabases({"/MyRoot"});
        stand.Runtime.WaitFor("a search", [&] { return !searches.empty(); });

        // when
        searches.clear();
        searches.Stop();
        stand.SendMkDir(1000, "directory");

        // then
        stand.WaitMkDirReply();
        const auto batch = stand.ReadTxEvents(1);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetTxId(), 1000u);
    }

    Y_UNIT_TEST(ShouldDelayOnlyDdlsOfDatabaseWhoseSearchHangs) {
        // given
        TDdlJournalStand stand;
        const ui64 hungSchemeShardId = stand.CreateDatabase(100, "hung");
        const ui64 recordedSchemeShardId = stand.CreateDatabase(110, "recorded");
        const ui64 anotherSchemeShardId = stand.CreateDatabase(120, "another");
        TBlockEvents<TEvTxProxySchemeCache::TEvNavigateKeySet> searches(stand.Runtime, [](const auto& ev) {
            const auto& entries = ev->Get()->Request->ResultSet;
            return AnyOf(entries, [](const auto& entry) {
                return entry.Path == TVector<TString>{"MyRoot", "hung"};
            });
        });
        stand.SetJournalDatabases({"/MyRoot/hung", "/MyRoot/recorded"});

        // when
        stand.SendMkDir(1000, "directory", "/MyRoot/another", anotherSchemeShardId);
        stand.WaitMkDirReply();
        stand.SendMkDir(1001, "directory", "/MyRoot/recorded", recordedSchemeShardId);
        stand.WaitMkDirReply();
        stand.SendMkDir(1002, "directory", "/MyRoot/hung", hungSchemeShardId);

        // then
        stand.WaitMkDirRejected();
        const auto batch = stand.ReadTxEvents(1, "/MyRoot/recorded");
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetTxId(), 1001u);
    }

    Y_UNIT_TEST(ShouldNameDatabaseOfObjectWhenSchemeShardServesSeveralDatabases) {
        // given
        TDdlJournalStand stand;
        stand.CreateLegacyDatabase(100);
        stand.SetJournalDatabases({"/MyRoot"});

        // when
        stand.SendMkDir(1000, "directory", "/MyRoot/legacy");

        // then
        const auto batch = stand.ReadTxEvents(1);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetDatabase().GetPath(), "/MyRoot/legacy");
    }

    Y_UNIT_TEST(ShouldCloseOnlyItsJournalWhenDatabaseIsDeleted) {
        // given
        TDdlJournalStand stand;
        const ui64 schemeShardId = stand.CreateDatabase(100, "USER_0");
        stand.SetJournalDatabases({"/MyRoot", "/MyRoot/USER_0"});
        stand.SendMkDir(1000, "directory", "/MyRoot/USER_0", schemeShardId);
        stand.WaitMkDirReply();
        stand.ReadTxEvents(1, "/MyRoot/USER_0");

        // when
        TestForceDropExtSubDomain(stand.Runtime, 110, "/MyRoot", "USER_0");
        stand.Env.TestWaitNotification(stand.Runtime, 110);

        // then
        stand.WaitForReadStatus("/MyRoot/USER_0", NKikimrScheme::TEvTxEventsBatch::STATUS_OVERLOADED);
        stand.ReadTxEvents(1);
        stand.SendMkDir(1001, "root_directory");
        const auto rootBatch = stand.ReadTxEvents(2);
        UNIT_ASSERT_VALUES_EQUAL(rootBatch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(rootBatch.GetItems(0).GetTxId(), 1001u);
    }

    Y_UNIT_TEST(ShouldRecordFirstDdlWhenDatabaseIsCreatedAfterGatewayStart) {
        // given
        TDdlJournalStand stand;
        stand.SetJournalDatabases({"/MyRoot/USER_0"});
        const ui64 schemeShardId = stand.CreateDatabase(100, "USER_0");

        // when
        stand.SendMkDir(1000, "directory", "/MyRoot/USER_0", schemeShardId);

        // then
        const auto batch = stand.ReadTxEvents(1, "/MyRoot/USER_0");
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetTxId(), 1000u);
    }

    Y_UNIT_TEST_TWIN(ShouldRecordSamePathWhenDatabaseIsRecreated, DeletedWithoutNotification) {
        // given
        TDdlJournalStand stand;
        const ui64 oldSchemeShardId = stand.CreateDatabase(100, "USER_0");
        stand.SetJournalDatabases({"/MyRoot/USER_0"});
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> interruptedDdls(stand.Runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTxId() == 1000;
        });
        stand.SendMkDir(1000, "directory", "/MyRoot/USER_0", oldSchemeShardId);
        stand.Runtime.WaitFor("an interrupted DDL", [&] { return !interruptedDdls.empty(); });
        TBlockEvents<TEvTxProxySchemeCache::TEvWatchNotifyDeleted> notifications(stand.Runtime, [](const auto&) {
            return DeletedWithoutNotification;
        });

        // when
        TestForceDropExtSubDomain(stand.Runtime, 110, "/MyRoot", "USER_0");
        stand.Env.TestWaitNotification(stand.Runtime, 110);
        if (DeletedWithoutNotification) {
            stand.RebootGateway();
        }
        const ui64 newSchemeShardId = stand.CreateDatabase(120, "USER_0");
        stand.SendMkDir(1001, "directory", "/MyRoot/USER_0", newSchemeShardId);

        // then
        const auto batch = stand.ReadTxEvents(1, "/MyRoot/USER_0");
        UNIT_ASSERT_VALUES_UNEQUAL(oldSchemeShardId, newSchemeShardId);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetTxId(), 1001u);
    }

    Y_UNIT_TEST(ShouldRecordDdlWhenDatabaseIsRecreatedOnSameSchemeShard) {
        // given
        TDdlJournalStand stand;
        stand.CreateLegacyDatabase(100);
        stand.SetJournalDatabases({"/MyRoot/legacy"});
        stand.SendMkDir(1000, "directory", "/MyRoot/legacy");
        stand.WaitMkDirReply();
        stand.ReadTxEvents(1, "/MyRoot/legacy");

        // when
        TestForceDropSubDomain(stand.Runtime, 110, "/MyRoot", "legacy");
        stand.Env.TestWaitNotification(stand.Runtime, 110);
        stand.WaitForReadStatus("/MyRoot/legacy", NKikimrScheme::TEvTxEventsBatch::STATUS_OVERLOADED);
        stand.CreateLegacyDatabase(120);
        stand.SendMkDir(1001, "directory", "/MyRoot/legacy");

        // then
        stand.WaitForTxId("/MyRoot/legacy", 1001);
    }

    Y_UNIT_TEST(ShouldRequireResyncWhenEventIsLargerThanLimit) {
        // given
        TDdlJournalStand stand;
        stand.SetJournalDatabases({"/MyRoot"});
        stand.SendMkDir(1000, "first");
        stand.ReadTxEvents(1);
        TControlBoard::SetValue(1, stand.Runtime.GetAppData().Icb->DdlGatewayControls.JournalMaxEventBytes);

        // when
        stand.SendMkDir(1001, "second");

        // then
        stand.WaitForReadStatus("/MyRoot", NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }

    Y_UNIT_TEST(ShouldRequireResyncWhenJournalLimitIsLoweredAndExceeded) {
        // given
        TDdlJournalStand stand;
        stand.SetJournalDatabases({"/MyRoot"});
        stand.SendMkDir(1000, "first");
        stand.ReadTxEvents(1);
        TControlBoard::SetValue(1, stand.Runtime.GetAppData().Icb->DdlGatewayControls.JournalMaxEntries);

        // when
        stand.SendMkDir(1001, "second");

        // then
        stand.WaitForReadStatus("/MyRoot", NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }
}

}
