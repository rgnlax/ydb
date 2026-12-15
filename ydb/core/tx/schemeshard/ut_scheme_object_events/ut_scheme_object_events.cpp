#include <ydb/core/scheme_object_events/events.h>
#include <ydb/core/scheme_object_events/outbox.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/replication/controller/scheme_object_event_handlers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/olap_helpers.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/public/lib/value/value.h>

#include <google/protobuf/util/message_differencer.h>

#include <util/generic/algorithm.h>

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

void CheckOwnerAltered(const NKikimrSchemeObjectEvents::TEvent& event, const NKikimrSchemeOp::TDirEntry& self) {
    UNIT_ASSERT_C(event.HasOwnerAltered(), event.ShortDebugString());
    UNIT_ASSERT_VALUES_EQUAL(event.GetOwnerAltered().GetOwner(), self.GetOwner());
    UNIT_ASSERT_VALUES_EQUAL(event.GetVersion(), self.GetVersion().GetChildrenVersion());
}

TString FormatAttributes(const google::protobuf::RepeatedPtrField<NKikimrSchemeObjectEvents::TUserAttribute>& attributes) {
    TStringBuilder result;
    for (const auto& attribute : attributes) {
        if (!result.empty()) {
            result << ",";
        }
        result << attribute.GetKey() << "=" << attribute.GetValue();
    }
    return result;
}

void DropRootDir(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId, const TString& name) {
    TestRmDir(runtime, ++txId, "/MyRoot", name);
    env.TestWaitNotification(runtime, txId);
}

void RunPublishingOperations(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId) {
    CreateRootDir(runtime, env, txId, "DirB");
    TestUserAttrs(runtime, ++txId, "/MyRoot", "DirB", AlterUserAttrs({{"AttrA", "1"}}));
    env.TestWaitNotification(runtime, txId);
    TestModifyACL(runtime, ++txId, "/MyRoot", "DirB", MakeGrant("user1@builtin").SerializeAsString(), "user1@builtin");
    DropRootDir(runtime, env, txId, "DirB");
}

}

Y_UNIT_TEST_SUITE(TSchemeShardSchemeObjectEventsTest) {

    Y_UNIT_TEST(SecretEventPreservesLocalValue) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);
        CreateEventsTopic(runtime, env, txId);
        TestCreateSecret(runtime, ++txId, "/MyRoot", R"(Name: "secret27" Value: "test-initial")");
        env.TestWaitNotification(runtime, txId);
        TestAlterSecret(runtime, ++txId, "/MyRoot", R"(Name: "secret27" Value: "test-source")");
        env.TestWaitNotification(runtime, txId);
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2);
        UNIT_ASSERT(events.front().HasSecretCreated());
        UNIT_ASSERT(events.back().HasSecretAltered());
        for (const auto& event : events) {
            const TString body = event.SerializeAsString();
            UNIT_ASSERT(!body.Contains("test-initial") && !body.Contains("test-source"));
        }
        TestAlterSecret(runtime, ++txId, "/MyRoot", R"(Name: "secret27" Value: "test-local")");
        env.TestWaitNotification(runtime, txId);

        // when
        const auto* handler = NReplication::NController::FindSchemeObjectEventHandler(events.back().GetChangeCase());
        UNIT_ASSERT(handler);
        auto request = MakeHolder<TEvTx>(++txId, TTestTxConfig::SchemeShard);
        auto& tx = *request->Record.AddTransaction();
        tx = std::get<NKikimrSchemeOp::TModifyScheme>(handler->BuildOperation(events.back(), "/MyRoot/secret27", {}));
        tx.SetInternal(true);
        AsyncSend(runtime, TTestTxConfig::SchemeShard, request.Release());
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusAccepted}});
        env.TestWaitNotification(runtime, txId);

        // then
        NKikimrSchemeOp::TDescribeOptions options;
        options.SetReturnSecretValue(true);
        const auto result = DescribePath(runtime, "/MyRoot/secret27", options);
        const auto& secret = result.GetPathDescription().GetSecretDescription();
        UNIT_ASSERT_VALUES_EQUAL(secret.GetVersion(), 3);
        UNIT_ASSERT(secret.GetValue() == "test-local");
    }

    Y_UNIT_TEST(ReplaySystemViewLifecycleThroughSchemeShard) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);
        CreateEventsTopic(runtime, env, txId);
        TestCreateSysView(runtime, ++txId, "/MyRoot/.sys", R"(Name: "sys27" Type: 1)");
        env.TestWaitNotification(runtime, txId);
        const auto created = DescribePath(runtime, "/MyRoot/.sys/sys27");
        TestDropSysView(runtime, ++txId, "/MyRoot/.sys", "sys27");
        env.TestWaitNotification(runtime, txId);
        TestLs(runtime, "/MyRoot/.sys/sys27", false, NLs::PathNotExist);

        // when
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2);
        UNIT_ASSERT(events.front().HasSysViewCreated());
        UNIT_ASSERT(events.back().HasSysViewDropped());
        const auto replay = [&](const auto& event) {
            const auto* handler = NReplication::NController::FindSchemeObjectEventHandler(event.GetChangeCase());
            UNIT_ASSERT(handler);
            auto request = MakeHolder<TEvTx>(++txId, TTestTxConfig::SchemeShard);
            auto& tx = *request->Record.AddTransaction();
            tx = std::get<NKikimrSchemeOp::TModifyScheme>(handler->BuildOperation(event, "/MyRoot", {}));
            tx.SetInternal(true);
            AsyncSend(runtime, TTestTxConfig::SchemeShard, request.Release());
            TestModificationResults(runtime, txId, {{NKikimrScheme::StatusAccepted}});
            env.TestWaitNotification(runtime, txId);
        };

        // then
        replay(events.front());
        const auto restored = DescribePath(runtime, "/MyRoot/.sys/sys27");
        UNIT_ASSERT_VALUES_EQUAL(restored.GetPathDescription().GetSysViewDescription().GetType(),
            created.GetPathDescription().GetSysViewDescription().GetType());
        replay(events.back());
        TestLs(runtime, "/MyRoot/.sys/sys27", false, NLs::PathNotExist);
    }

    Y_UNIT_TEST(LoginEventsOnlyContainPrincipalMetadata) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);
        CreateEventsTopic(runtime, env, txId);
        const auto hashes = MakeTestPasswordHashes("outbox-test-only");

        // when
        CreateAlterLoginCreateUser(runtime, ++txId, "/MyRoot", "reader27", hashes.HashedPassword);
        ChangeIsEnabledUser(runtime, ++txId, "/MyRoot", "reader27", false);
        CreateAlterLoginCreateGroup(runtime, ++txId, "/MyRoot", "team27");
        AlterLoginAddGroupMembership(runtime, ++txId, "/MyRoot", "reader27", "team27");
        AlterLoginRemoveGroupMembership(runtime, ++txId, "/MyRoot", "reader27", "team27");
        CreateAlterLoginRemoveGroup(runtime, ++txId, "/MyRoot", "team27");
        CreateAlterLoginRemoveUser(runtime, ++txId, "/MyRoot", "reader27");

        // then
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 7);
        UNIT_ASSERT_VALUES_EQUAL(events[0].GetUserCreated().GetUser(), "reader27");
        UNIT_ASSERT(events[0].GetUserCreated().GetCanLogin());
        UNIT_ASSERT_VALUES_EQUAL(events[1].GetUserAltered().GetUser(), "reader27");
        UNIT_ASSERT(!events[1].GetUserAltered().GetCanLogin());
        UNIT_ASSERT_VALUES_EQUAL(events[2].GetGroupCreated().GetGroup(), "team27");
        UNIT_ASSERT_VALUES_EQUAL(events[3].GetGroupAltered().GetMember(), "reader27");
        UNIT_ASSERT(events[3].GetGroupAltered().GetAdd());
        UNIT_ASSERT_VALUES_EQUAL(events[4].GetGroupAltered().GetMember(), "reader27");
        UNIT_ASSERT(!events[4].GetGroupAltered().GetAdd());
        UNIT_ASSERT_VALUES_EQUAL(events[5].GetGroupDropped().GetGroup(), "team27");
        UNIT_ASSERT_VALUES_EQUAL(events[6].GetUserDropped().GetUser(), "reader27");
        for (const auto& event : events) {
            UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetPath().GetPath(), "/MyRoot");
            const TString body = event.SerializeAsString();
            UNIT_ASSERT(!body.Contains(hashes.HashedPassword));
            UNIT_ASSERT(!body.Contains("outbox-test-only"));
        }
    }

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

        // when
        RunPublishingOperations(runtime, env, txId);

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

        // when
        RunPublishingOperations(runtime, env, txId);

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
        CreateEventsTopic(runtime, env, txId);
        TestDropPQGroup(runtime, ++txId, "/MyRoot/.metadata", "scheme_object_events");
        env.TestWaitNotification(runtime, txId);

        // when
        RunPublishingOperations(runtime, env, txId);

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

    Y_UNIT_TEST(CoordinationNodeCreatedBeforeTopicDoesNotStartPublishingOnAlter) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue enqueue(runtime);
        TestCreateKesus(runtime, ++txId, "/MyRoot", R"(Name: "OldCoord")");
        env.TestWaitNotification(runtime, txId);
        CreateEventsTopic(runtime, env, txId);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        TestAlterKesus(runtime, ++txId, "/MyRoot", R"(Name: "OldCoord" Config { session_grace_period_millis: 2300 })");
        env.TestWaitNotification(runtime, txId);
        TestDropKesus(runtime, ++txId, "/MyRoot", "OldCoord");
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT(ReadEventsOutbox(runtime).empty());
        UNIT_ASSERT(enqueue.empty());
    }

    Y_UNIT_TEST(CoordinationNodePublicationPrecedesResourcesAfterReboot) {
        using TEvents = NSchemeObjectEvents::TEvSchemeObjectEvents;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue enqueue(runtime);
        TBlockEvents<TEvents::TEvDelivered> delivered(runtime);
        CreateEventsTopic(runtime, env, txId);
        TestCreateKesus(runtime, ++txId, "/MyRoot", R"(Name: "Coord")");
        env.TestWaitNotification(runtime, txId);
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1);
        UNIT_ASSERT(events.front().HasCoordinationNodeCreated());
        const auto pathId = events.front().GetEntity().GetPath().GetPathId();
        auto check = [&]() {
            auto request = MakeHolder<TEvents::TEvCheckNodePublished>();
            request->Record.CopyFrom(pathId);
            const auto edge = runtime.AllocateEdgeActor();
            runtime.Send(new IEventHandle(enqueue.back()->Sender, edge, request.Release()));
            return runtime.GrabEdgeEvent<TEvents::TEvNodePublished>(edge, TDuration::MilliSeconds(100));
        };
        UNIT_ASSERT(!enqueue.empty());
        UNIT_ASSERT(!check());

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        CreateRootDir(runtime, env, txId, "AfterReboot");
        UNIT_ASSERT(enqueue.size() >= 2);
        UNIT_ASSERT(!check());

        delivered.Stop();
        runtime.Send(new IEventHandle(enqueue.back()->Sender, runtime.AllocateEdgeActor(),
            new TEvents::TEvDelivered(TVector<ui64>{events.front().GetSeqNo()})));
        env.SimulateSleep(runtime, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(ReadEventsOutbox(runtime).size(), 1);
        const auto reply = check();
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetLocalId(), pathId.GetLocalId());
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

    Y_UNIT_TEST(OwnerChangePublishesOwnerAndVersion) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        CreateRootDir(runtime, env, txId, "DirA");
        CreateEventsTopic(runtime, env, txId);

        // when
        TestModifyACL(runtime, ++txId, "/MyRoot", "DirA", "", "user1@builtin");

        // then
        const auto self = DescribeSelf(runtime, "/MyRoot/DirA");
        UNIT_ASSERT_VALUES_EQUAL(self.GetOwner(), "user1@builtin");
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1);
        CheckPathEntity(events.front(), self, "/MyRoot/DirA");
        CheckOwnerAltered(events.front(), self);
    }

    Y_UNIT_TEST(CommitLogMediaDeltaKeepsPhysicalChannels) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true).NStoragePools(3));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);
        for (const auto* name : {"orders", "replica"}) {
            TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "%s"
                Columns { Name: "id" Type: "Uint64" }
                KeyColumnNames: ["id"]
                UniformPartitionsCount: 2
                PartitionConfig { ColumnFamilies { Id: 0 StorageConfig {
                    SysLog { PreferredPoolKind: "pool-kind-1" }
                    Log { PreferredPoolKind: "pool-kind-2" }
                    Data { PreferredPoolKind: "pool-kind-3" }
                } } }
            )", name));
            env.TestWaitNotification(runtime, txId);
        }
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        CreateEventsTopic(runtime, env, txId);
        const auto bindings = [&] {
            return LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, R"((
                (let range '('('ShardId (Null) (Void)) '('ChannelId (Null) (Void))))
                (let fields '('ShardId 'ChannelId 'PoolName 'Binding))
                (let shards '('('ShardIdx (Null) (Void))))
                (return (AsList
                    (SetResult 'Bindings (SelectRange 'ChannelsBinding range fields '()))
                    (SetResult 'Rooms (SelectRange 'TableShardPartitionConfigs shards '('ShardIdx 'PartitionConfig) '()))
                ))
            ))").SerializeAsString();
        };
        const auto before = bindings();
        // Moving data from channel 2 to the already bound channel 1 would only change rooms.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "orders"
            PartitionConfig { ColumnFamilies { Id: 0 StorageConfig {
                SysLog { PreferredPoolKind: "pool-kind-1" AllowOtherKinds: false }
                Data { PreferredPoolKind: "pool-kind-2" AllowOtherKinds: false }
            } } }
        )", {NKikimrScheme::StatusInvalidParameter});
        for (const auto* channel : {
            R"(SysLog { PreferredPoolKind: "pool-kind-1" AllowOtherKinds: false })",
            R"(Log { PreferredPoolKind: "pool-kind-2" AllowOtherKinds: false })"})
        {
            TestAlterTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "orders"
                PartitionConfig { ColumnFamilies { Id: 0 StorageConfig { %s } } }
            )", channel));
            env.TestWaitNotification(runtime, txId);
        }
        // Repeating mandatory SysLog is still explicit. Data cannot reuse channel 0,
        // so this request would physically add a new channel.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "orders"
            PartitionConfig { ColumnFamilies { Id: 0 StorageConfig {
                SysLog { PreferredPoolKind: "pool-kind-1" AllowOtherKinds: false }
                Data { PreferredPoolKind: "pool-kind-1" AllowOtherKinds: false }
            } } }
        )", {NKikimrScheme::StatusInvalidParameter});
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "orders"
            PartitionConfig { ColumnFamilies { Id: 0 StorageConfig {
                Log { PreferredPoolKind: "pool-kind-2" AllowOtherKinds: true }
            } } }
        )", {NKikimrScheme::StatusInvalidParameter});

        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2);
        for (size_t i = 0; i < events.size(); ++i) {
            const auto& event = events[i];
            UNIT_ASSERT(event.HasTableAltered());
            const auto& settings = event.GetTableAltered().GetSettings();
            UNIT_ASSERT_VALUES_EQUAL(settings.ColumnFamiliesSize(), 1);
            const auto& delta = settings.GetColumnFamilies(0).GetStorageConfig();
            UNIT_ASSERT_VALUES_EQUAL(delta.HasSysLog(), i == 0);
            UNIT_ASSERT_VALUES_EQUAL(delta.HasLog(), i == 1);
            UNIT_ASSERT(!delta.HasData());
            const auto& log = i ? delta.GetLog() : delta.GetSysLog();
            UNIT_ASSERT(!log.GetAllowOtherKinds());
            UNIT_ASSERT_VALUES_EQUAL(log.GetPreferredPoolKind(), i ? "pool-kind-2" : "pool-kind-1");

            const auto* handler = NReplication::NController::FindSchemeObjectEventHandler(event.GetChangeCase());
            UNIT_ASSERT(handler);
            for (ui32 delivery = 0; delivery < 2; ++delivery) {
                auto request = MakeHolder<TEvTx>(++txId, TTestTxConfig::SchemeShard);
                auto& tx = *request->Record.AddTransaction();
                tx = std::get<NKikimrSchemeOp::TModifyScheme>(handler->BuildOperation(event, "/MyRoot/replica", {}));
                tx.SetInternal(true);
                AsyncSend(runtime, TTestTxConfig::SchemeShard, request.Release());
                TestModificationResult(runtime, txId);
                env.TestWaitNotification(runtime, txId);
            }
            const auto replica = DescribePath(runtime, "/MyRoot/replica");
            const auto& storage = replica.GetPathDescription().GetTable().GetPartitionConfig().GetColumnFamilies(0).GetStorageConfig();
            UNIT_ASSERT(!storage.GetSysLog().GetAllowOtherKinds());
            UNIT_ASSERT_VALUES_EQUAL(storage.GetLog().GetAllowOtherKinds(), i == 0);
            UNIT_ASSERT(storage.GetData().GetAllowOtherKinds());
        }
        UNIT_ASSERT_VALUES_EQUAL(bindings(), before);
        // Inheriting the same mandatory logs must not block an ordinary data ALTER.
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "orders"
            PartitionConfig { ColumnFamilies { Id: 0 StorageConfig {
                Data { PreferredPoolKind: "pool-kind-1" AllowOtherKinds: false }
            } } }
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(bindings() != before);
    }

    Y_UNIT_TEST_FLAGS(CommitLogMediaRequiresEveryShardBinding, MissingKind, Replay) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true).NStoragePools(1));
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "orders"
            Columns { Name: "id" Type: "Uint64" }
            KeyColumnNames: ["id"]
            UniformPartitionsCount: 2
            PartitionConfig { ColumnFamilies { Id: 0 StorageConfig {
                SysLog {}
                Log {}
                Data { PreferredPoolKind: "pool-kind-1" }
            } } }
        )");
        env.TestWaitNotification(runtime, txId);
        const TString requireBoth = R"(
            Name: "orders"
            PartitionConfig { ColumnFamilies { Id: 0 StorageConfig {
                SysLog { PreferredPoolKind: "pool-kind-1" AllowOtherKinds: false }
                Log { PreferredPoolKind: "pool-kind-1" AllowOtherKinds: false }
            } } }
        )";
        if (Replay) {
            TestAlterTable(runtime, ++txId, "/MyRoot", requireBoth);
            env.TestWaitNotification(runtime, txId);
        }
        const auto table = DescribePath(runtime, "/MyRoot/orders", true);
        const auto& partitions = table.GetPathDescription().GetTablePartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 2);
        if (MissingKind) {
            const auto shard = ResolveLocalShardIdxByTabletId(runtime, partitions.Get(1).GetDatashardId());
            UNIT_ASSERT(shard);
            // Restore a legacy channel that has only a pool name, with no recorded kind.
            LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, Sprintf(R"((
                (let key '('('ShardId (Uint64 '%lu)) '('ChannelId (Uint32 '1))))
                (let value '('('Binding (String '""))))
                (return (AsList (UpdateRow 'ChannelsBinding key value)))
            ))", shard));
        }
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TBlockEventEnqueue blockedEnqueue(runtime);
        CreateEventsTopic(runtime, env, txId);
        TestAlterTable(runtime, ++txId, "/MyRoot", requireBoth,
            {MissingKind ? NKikimrScheme::StatusInvalidParameter : NKikimrScheme::StatusAccepted});
        if (!MissingKind) {
            env.TestWaitNotification(runtime, txId);
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadEventsOutbox(runtime).size(), MissingKind || Replay ? 0 : 1);
        const auto after = DescribePath(runtime, "/MyRoot/orders");
        const auto& storage = after.GetPathDescription().GetTable().GetPartitionConfig().GetColumnFamilies(0).GetStorageConfig();
        UNIT_ASSERT_VALUES_EQUAL(storage.GetSysLog().GetAllowOtherKinds(), MissingKind && !Replay);
        UNIT_ASSERT_VALUES_EQUAL(storage.GetLog().GetAllowOtherKinds(), MissingKind && !Replay);
    }

    Y_UNIT_TEST(ExternalBlobAlterKeepsStoragePoolsLocal) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);
        CreateEventsTopic(runtime, env, txId);
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "orders"
            Columns { Name: "id" Type: "Uint64" }
            KeyColumnNames: ["id"]
            PartitionConfig {
                ColumnFamilies {
                    Id: 0
                    StorageConfig {
                        SysLog { PreferredPoolKind: "pool-kind-1" }
                        Log { PreferredPoolKind: "pool-kind-1" }
                        Data { PreferredPoolKind: "pool-kind-1" }
                        External { PreferredPoolKind: "pool-kind-2" }
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // when
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "orders"
            PartitionConfig { ColumnFamilies { Id: 0 StorageConfig { ExternalThreshold: 524288 } } }
        )");
        env.TestWaitNotification(runtime, txId);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "orders"
            PartitionConfig { ColumnFamilies { Id: 0 StorageConfig { ExternalThreshold: 0 } } }
        )");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 3);
        const auto& created = events.front().GetTableCreated().GetSettings();
        UNIT_ASSERT_VALUES_EQUAL(created.ColumnFamiliesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(created.GetColumnFamilies(0).GetStorageConfig().GetExternal().GetPreferredPoolKind(), "pool-kind-2");
        for (size_t i = 1; i < events.size(); ++i) {
            const auto& settings = events[i].GetTableAltered().GetSettings();
            UNIT_ASSERT_VALUES_EQUAL(settings.ColumnFamiliesSize(), 1);
            NKikimrSchemeOp::TFamilyDescription expected;
            expected.SetId(0);
            expected.MutableStorageConfig()->SetExternalThreshold(i == 1 ? 524288 : 0);
            const auto& actual = settings.GetColumnFamilies(0);
            UNIT_ASSERT_C(google::protobuf::util::MessageDifferencer::Equals(actual, expected),
                "Expected " << expected.ShortDebugString() << " but got " << actual.ShortDebugString());
        }
    }

    Y_UNIT_TEST(MixedExternalBlobAlterKeepsReplicaPoolsByFamilyId) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);
        const auto create = [&](const TString& name, const TString& pool, ui32 channels) {
            NKikimrSchemeOp::TTableDescription table;
            table.SetName(name);
            auto* key = table.AddColumns();
            key->SetName("id");
            key->SetType("Uint64");
            table.AddKeyColumnNames("id");
            auto* config = table.MutablePartitionConfig();
            auto* primary = config->AddColumnFamilies();
            primary->SetId(0);
            auto* storage = primary->MutableStorageConfig();
            storage->SetExternalThreshold(524288);
            storage->SetExternalChannelsCount(channels);
            auto* payload = config->AddColumnFamilies();
            payload->SetId(7);
            payload->SetName("payload");
            for (auto* setting : {storage->MutableSysLog(), storage->MutableLog(), storage->MutableData(),
                    storage->MutableExternal(), payload->MutableStorageConfig()->MutableData()}) {
                setting->SetPreferredPoolKind(pool);
                setting->SetAllowOtherKinds(false);
            }
            TestCreateTable(runtime, ++txId, "/MyRoot", table.DebugString());
            env.TestWaitNotification(runtime, txId);
        };
        create("orders", "pool-kind-1", 2);
        create("replica", "pool-kind-2", 3);
        CreateEventsTopic(runtime, env, txId);

        // when
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "orders"
            PartitionConfig {
                ColumnFamilies { Id: 7 ColumnCodec: ColumnCodecLZ4 }
                ColumnFamilies { Id: 0 ColumnCodec: ColumnCodecLZ4 StorageConfig { ExternalThreshold: 0 } }
                ColumnFamilies { Id: 42 Name: "extra" StorageConfig { Data { PreferredPoolKind: "pool-kind-1" } } }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1);
        UNIT_ASSERT(events.front().HasTableAltered());
        const auto* handler = NReplication::NController::FindSchemeObjectEventHandler(events.front().GetChangeCase());
        UNIT_ASSERT(handler);
        auto request = MakeHolder<TEvTx>(++txId, TTestTxConfig::SchemeShard);
        auto& tx = *request->Record.AddTransaction();
        tx = std::get<NKikimrSchemeOp::TModifyScheme>(handler->BuildOperation(events.front(), "/MyRoot/replica", {}));
        tx.SetInternal(true);
        AsyncSend(runtime, TTestTxConfig::SchemeShard, request.Release());
        TestModificationResult(runtime, txId);
        env.TestWaitNotification(runtime, txId);

        // then
        const auto result = DescribePath(runtime, "/MyRoot/replica", true);
        const auto& families = result.GetPathDescription().GetTable().GetPartitionConfig().GetColumnFamilies();
        const auto* primary = FindIfPtr(families, [](const auto& family) { return family.GetId() == 0; });
        const auto* payload = FindIfPtr(families, [](const auto& family) { return family.GetId() == 7; });
        const auto* extra = FindIfPtr(families, [](const auto& family) { return family.GetId() == 42; });
        UNIT_ASSERT(primary && payload && extra);
        const auto& storage = primary->GetStorageConfig();
        UNIT_ASSERT(storage.HasExternalThreshold());
        UNIT_ASSERT_VALUES_EQUAL(storage.GetExternalThreshold(), 0);
        UNIT_ASSERT_VALUES_EQUAL(storage.GetExternalChannelsCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(storage.GetSysLog().GetPreferredPoolKind(), "pool-kind-2");
        UNIT_ASSERT_VALUES_EQUAL(storage.GetLog().GetPreferredPoolKind(), "pool-kind-2");
        UNIT_ASSERT_VALUES_EQUAL(storage.GetData().GetPreferredPoolKind(), "pool-kind-2");
        UNIT_ASSERT_VALUES_EQUAL(storage.GetExternal().GetPreferredPoolKind(), "pool-kind-2");
        UNIT_ASSERT_VALUES_EQUAL(payload->GetStorageConfig().GetData().GetPreferredPoolKind(), "pool-kind-2");
        UNIT_ASSERT_EQUAL(primary->GetColumnCodec(), NKikimrSchemeOp::ColumnCodecLZ4);
        UNIT_ASSERT_EQUAL(payload->GetColumnCodec(), NKikimrSchemeOp::ColumnCodecLZ4);
        UNIT_ASSERT_VALUES_EQUAL(extra->GetName(), "extra");
        UNIT_ASSERT_VALUES_EQUAL(extra->GetStorageConfig().GetData().GetPreferredPoolKind(), "pool-kind-1");
    }

    Y_UNIT_TEST(OwnerChangeOfTablePublishesOnlyTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "ByValue"
              KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);
        CreateEventsTopic(runtime, env, txId);

        // when
        TestModifyACL(runtime, ++txId, "/MyRoot", "Table", "", "user1@builtin");

        // then
        const auto self = DescribeSelf(runtime, "/MyRoot/Table");
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1);
        CheckPathEntity(events.front(), self, "/MyRoot/Table");
        CheckOwnerAltered(events.front(), self);
    }

    Y_UNIT_TEST(GrantAndOwnerInOneRequestKeepOrder) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        CreateRootDir(runtime, env, txId, "DirA");
        CreateEventsTopic(runtime, env, txId);

        // when
        const auto grant = MakeGrant("user1@builtin");
        TestModifyACL(runtime, ++txId, "/MyRoot", "DirA", grant.SerializeAsString(), "user2@builtin");

        // then
        const auto self = DescribeSelf(runtime, "/MyRoot/DirA");
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(events.at(0).GetSeqNo() + 1, events.at(1).GetSeqNo());
        CheckGrantsAltered(events.at(0), self, grant);
        CheckOwnerAltered(events.at(1), self);
    }

    Y_UNIT_TEST(UserAttributesPublishDiffAndResult) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        TestMkDir(runtime, ++txId, "/MyRoot", "DirA", {NKikimrScheme::StatusAccepted},
            AlterUserAttrs({{"AttrA", "1"}, {"AttrB", "2"}, {"AttrD", "4"}}));
        env.TestWaitNotification(runtime, txId);
        CreateEventsTopic(runtime, env, txId);

        // when
        TestUserAttrs(runtime, ++txId, "/MyRoot", "DirA", AlterUserAttrs({{"AttrA", "10"}, {"AttrC", "3"}}, {"AttrB"}));
        env.TestWaitNotification(runtime, txId);

        // then
        const auto self = DescribeSelf(runtime, "/MyRoot/DirA");
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1);
        const auto& event = events.front();
        CheckPathEntity(event, self, "/MyRoot/DirA");
        UNIT_ASSERT_C(event.HasUserAttributesAltered(), event.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(event.GetVersion(), self.GetVersion().GetUserAttrsVersion());
        const auto& change = event.GetUserAttributesAltered();
        UNIT_ASSERT_VALUES_EQUAL(FormatAttributes(change.GetChanged()), "AttrA=10,AttrC=3");
        UNIT_ASSERT_VALUES_EQUAL(change.RemovedSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(change.GetRemoved(0), "AttrB");
        UNIT_ASSERT_VALUES_EQUAL(FormatAttributes(change.GetAttributes()), "AttrA=10,AttrC=3,AttrD=4");
    }

    Y_UNIT_TEST(DirectoryLifecyclePublishesCreatedAndDropped) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        CreateEventsTopic(runtime, env, txId);

        // when
        CreateRootDir(runtime, env, txId, "DirA");
        const auto self = DescribeSelf(runtime, "/MyRoot/DirA");
        DropRootDir(runtime, env, txId, "DirA");

        // then
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2);
        CheckPathEntity(events.at(0), self, "/MyRoot/DirA");
        UNIT_ASSERT_C(events.at(0).HasDirectoryCreated(), events.at(0).ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(events.at(0).GetVersion(), self.GetCreateStep());
        CheckPathEntity(events.at(1), self, "/MyRoot/DirA");
        UNIT_ASSERT_C(events.at(1).HasDirectoryDropped(), events.at(1).ShortDebugString());
        UNIT_ASSERT_GT(events.at(1).GetVersion(), events.at(0).GetVersion());
    }

    Y_UNIT_TEST(RecreatedDirectoryGetsNewPathId) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        CreateEventsTopic(runtime, env, txId);
        CreateRootDir(runtime, env, txId, "DirA");
        const auto first = DescribeSelf(runtime, "/MyRoot/DirA");
        DropRootDir(runtime, env, txId, "DirA");

        // when
        CreateRootDir(runtime, env, txId, "DirA");

        // then
        const auto second = DescribeSelf(runtime, "/MyRoot/DirA");
        UNIT_ASSERT_VALUES_UNEQUAL(first.GetPathId(), second.GetPathId());
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 3);
        CheckPathEntity(events.at(0), first, "/MyRoot/DirA");
        CheckPathEntity(events.at(1), first, "/MyRoot/DirA");
        UNIT_ASSERT_C(events.at(2).HasDirectoryCreated(), events.at(2).ShortDebugString());
        CheckPathEntity(events.at(2), second, "/MyRoot/DirA");
    }

    Y_UNIT_TEST(NoDirectoryOrAttributeEventsForSystemPaths) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);

        // given
        CreateEventsTopic(runtime, env, txId);

        // when
        TestMkDir(runtime, ++txId, "/MyRoot/.metadata", "other");
        env.TestWaitNotification(runtime, txId);
        TestUserAttrs(runtime, ++txId, "/MyRoot/.metadata", "other", AlterUserAttrs({{"AttrA", "1"}}));
        env.TestWaitNotification(runtime, txId);
        TestModifyACL(runtime, ++txId, "/MyRoot/.metadata", "other", "", "user1@builtin");
        TestRmDir(runtime, ++txId, "/MyRoot/.metadata", "other");
        env.TestWaitNotification(runtime, txId);

        // then
        UNIT_ASSERT(ReadEventsOutbox(runtime).empty());
        UNIT_ASSERT(blockedEnqueue.empty());
    }

}
