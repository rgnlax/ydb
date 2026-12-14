#include <ydb/core/scheme_object_events/outbox.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/public/lib/value/value.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

using TBlockEventEnqueue = TBlockEvents<NSchemeObjectEvents::TEvSchemeObjectEvents::TEvEnqueue>;

void CreateEventsTopic(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId) {
    TestMkDir(runtime, ++txId, "/MyRoot", ".metadata");
    env.TestWaitNotification(runtime, txId);

    TestCreatePQGroup(runtime, ++txId, "/MyRoot/.metadata", R"(
        Name: "scheme_object_events"
        TotalGroupCount: 1
        PartitionPerTablet: 1
        PQTabletConfig { PartitionConfig { LifetimeSeconds: 3600 } }
    )");
    env.TestWaitNotification(runtime, txId);
}

void CreateRootDir(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId, const TString& name) {
    TestMkDir(runtime, ++txId, "/MyRoot", name);
    env.TestWaitNotification(runtime, txId);
}

TVector<NKikimrSchemeObjectEvents::TEvent> ReadEventsOutbox(TTestActorRuntime& runtime) {
    const auto result = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, R"(
        (
            (let range '('('SeqNo (Null) (Void))))
            (let fields '('SeqNo 'Body))
            (return (AsList
                (SetResult 'Result (SelectRange 'SchemeObjectEventsOutbox range fields '()))
            ))
        )
    )");

    const auto rows = NClient::TValue::Create(result)["Result"]["List"];
    TVector<NKikimrSchemeObjectEvents::TEvent> events;
    for (int i = 0; i < static_cast<int>(rows.Size()); ++i) {
        auto& event = events.emplace_back();
        UNIT_ASSERT(event.ParseFromString(TString(rows[i]["Body"])));
        UNIT_ASSERT_VALUES_EQUAL(event.GetSeqNo(), static_cast<ui64>(rows[i]["SeqNo"]));
    }

    return events;
}

NKikimrSchemeOp::TDirEntry DescribeSelf(TTestActorRuntime& runtime, const TString& path) {
    return DescribePath(runtime, path).GetPathDescription().GetSelf();
}

NACLib::TDiffACL MakeGrant(const TString& sid) {
    NACLib::TDiffACL diff;
    diff.AddAccess(NACLib::EAccessType::Allow, NACLib::SelectRow, sid);
    return diff;
}

NACLib::TDiffACL MakeRevoke(const TString& sid) {
    NACLib::TDiffACL diff;
    diff.RemoveAccess(NACLib::EAccessType::Allow, NACLib::SelectRow, sid);
    return diff;
}

void CheckPathEntity(const NKikimrSchemeObjectEvents::TEvent& event, const NKikimrSchemeOp::TDirEntry& self, const TString& path) {
    UNIT_ASSERT_VALUES_EQUAL(event.GetProducerId(), TTestTxConfig::SchemeShard);
    UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetPath().GetPath(), path);
    UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetPath().GetPathId().GetOwnerId(), self.GetSchemeshardId());
    UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetPath().GetPathId().GetLocalId(), self.GetPathId());
}

void CheckGrantsAltered(const NKikimrSchemeObjectEvents::TEvent& event, const NKikimrSchemeOp::TDirEntry& self, const NACLib::TDiffACL& diff) {
    UNIT_ASSERT_C(event.HasGrantsAltered(), event.ShortDebugString());
    UNIT_ASSERT_VALUES_EQUAL(event.GetVersion(), self.GetVersion().GetACLVersion());
    UNIT_ASSERT_VALUES_EQUAL(event.GetGrantsAltered().GetDiff().ShortDebugString(), diff.ShortDebugString());

    NACLibProto::TACL acl;
    UNIT_ASSERT(acl.ParseFromString(self.GetACL()));
    UNIT_ASSERT_VALUES_EQUAL(event.GetGrantsAltered().GetAcl().ShortDebugString(), acl.ShortDebugString());
}

}

Y_UNIT_TEST_SUITE(TSchemeShardSchemeObjectEventsTest) {

    Y_UNIT_TEST(GrantPublishesDiffAclAndVersion) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        CreateRootDir(runtime, env, txId, "DirA");
        CreateEventsTopic(runtime, env, txId);

        // when
        const auto grant = MakeGrant("user1@builtin");
        TestModifyACL(runtime, ++txId, "/MyRoot", "DirA", grant.SerializeAsString(), "");

        // then
        const auto self = DescribeSelf(runtime, "/MyRoot/DirA");
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(events.front().GetSeqNo(), 1);
        CheckPathEntity(events.front(), self, "/MyRoot/DirA");
        CheckGrantsAltered(events.front(), self, grant);
        UNIT_ASSERT_VALUES_EQUAL(events.front().GetGrantsAltered().GetAcl().ACESize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(events.front().GetGrantsAltered().GetAcl().GetACE(0).GetSID(), "user1@builtin");
        UNIT_ASSERT_VALUES_EQUAL(blockedEnqueue.size(), 1);
    }

    Y_UNIT_TEST(RevokePublishesRemoveAndResultAcl) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        CreateRootDir(runtime, env, txId, "DirA");
        CreateEventsTopic(runtime, env, txId);
        TestModifyACL(runtime, ++txId, "/MyRoot", "DirA", MakeGrant("user1@builtin").SerializeAsString(), "");
        TestModifyACL(runtime, ++txId, "/MyRoot", "DirA", MakeGrant("user2@builtin").SerializeAsString(), "");

        // when
        const auto revoke = MakeRevoke("user1@builtin");
        TestModifyACL(runtime, ++txId, "/MyRoot", "DirA", revoke.SerializeAsString(), "");

        // then
        const auto self = DescribeSelf(runtime, "/MyRoot/DirA");
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(events.back().GetSeqNo(), 3);
        UNIT_ASSERT_VALUES_EQUAL(events.at(1).GetVersion() + 1, events.back().GetVersion());
        CheckPathEntity(events.back(), self, "/MyRoot/DirA");
        CheckGrantsAltered(events.back(), self, revoke);
        UNIT_ASSERT_VALUES_EQUAL(events.back().GetGrantsAltered().GetAcl().ACESize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(events.back().GetGrantsAltered().GetAcl().GetACE(0).GetSID(), "user2@builtin");
    }

    Y_UNIT_TEST(NoEventsWithoutFlag) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        CreateEventsTopic(runtime, env, txId);
        CreateRootDir(runtime, env, txId, "DirA");

        // when
        TestModifyACL(runtime, ++txId, "/MyRoot", "DirA", MakeGrant("user1@builtin").SerializeAsString(), "");

        // then
        UNIT_ASSERT(ReadEventsOutbox(runtime).empty());
        UNIT_ASSERT(blockedEnqueue.empty());
    }

    Y_UNIT_TEST(NoEventsWithoutEventsTopic) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        CreateRootDir(runtime, env, txId, ".metadata");
        CreateRootDir(runtime, env, txId, "DirA");

        // when
        TestModifyACL(runtime, ++txId, "/MyRoot", "DirA", MakeGrant("user1@builtin").SerializeAsString(), "");

        // then
        UNIT_ASSERT(ReadEventsOutbox(runtime).empty());
        UNIT_ASSERT(blockedEnqueue.empty());
    }

    Y_UNIT_TEST(NoEventsAfterEventsTopicDropped) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        CreateRootDir(runtime, env, txId, "DirA");
        CreateEventsTopic(runtime, env, txId);
        TestDropPQGroup(runtime, ++txId, "/MyRoot/.metadata", "scheme_object_events");
        env.TestWaitNotification(runtime, txId);

        // when
        TestModifyACL(runtime, ++txId, "/MyRoot", "DirA", MakeGrant("user1@builtin").SerializeAsString(), "");

        // then
        UNIT_ASSERT(ReadEventsOutbox(runtime).empty());
        UNIT_ASSERT(blockedEnqueue.empty());
    }

    Y_UNIT_TEST(NoEventsForSystemPaths) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        CreateEventsTopic(runtime, env, txId);

        // when
        TestMkDir(runtime, ++txId, "/MyRoot/.metadata", "other");
        env.TestWaitNotification(runtime, txId);
        TestModifyACL(runtime, ++txId, "/MyRoot", ".metadata", MakeGrant("user1@builtin").SerializeAsString(), "");
        TestModifyACL(runtime, ++txId, "/MyRoot/.metadata", "other", MakeGrant("user1@builtin").SerializeAsString(), "");

        // then
        UNIT_ASSERT(ReadEventsOutbox(runtime).empty());
        UNIT_ASSERT(blockedEnqueue.empty());
    }

    Y_UNIT_TEST(DeliveredRecordsLeaveOutbox) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        CreateRootDir(runtime, env, txId, "DirA");
        CreateEventsTopic(runtime, env, txId);
        TestModifyACL(runtime, ++txId, "/MyRoot", "DirA", MakeGrant("user1@builtin").SerializeAsString(), "");
        TestModifyACL(runtime, ++txId, "/MyRoot", "DirA", MakeGrant("user2@builtin").SerializeAsString(), "");
        UNIT_ASSERT_VALUES_EQUAL(ReadEventsOutbox(runtime).size(), 2);
        UNIT_ASSERT(!blockedEnqueue.empty());

        // when
        const TActorId schemeShard = blockedEnqueue.front()->Sender;
        runtime.Send(new IEventHandle(schemeShard, runtime.AllocateEdgeActor(),
            new NSchemeObjectEvents::TEvSchemeObjectEvents::TEvDelivered(TVector<ui64>{1})));
        env.SimulateSleep(runtime, TDuration::Seconds(1));

        // then
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(events.front().GetSeqNo(), 2);
    }

    Y_UNIT_TEST(RestartContinuesSequence) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        CreateRootDir(runtime, env, txId, "DirA");
        CreateEventsTopic(runtime, env, txId);
        TestModifyACL(runtime, ++txId, "/MyRoot", "DirA", MakeGrant("user1@builtin").SerializeAsString(), "");
        UNIT_ASSERT_VALUES_EQUAL(ReadEventsOutbox(runtime).back().GetSeqNo(), 1);

        // when
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        const auto grant = MakeGrant("user2@builtin");
        TestModifyACL(runtime, ++txId, "/MyRoot", "DirA", grant.SerializeAsString(), "");

        // then
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT(!events.empty());
        UNIT_ASSERT_VALUES_EQUAL(events.back().GetSeqNo(), 2);
        CheckGrantsAltered(events.back(), DescribeSelf(runtime, "/MyRoot/DirA"), grant);
    }

}
