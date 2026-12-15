#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/kesus/tablet/events.h>
#ifdef YDB_EMBEDDED_NBS_ENABLED
#include <ydb/core/nbs/cloud/blockstore/libs/storage/api/service.h>
#endif
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/scheme_object_events/database.h>
#include <ydb/core/scheme_object_events/events.h>
#include <ydb/core/scheme_object_events/outbox.h>
#include <ydb/core/scheme_object_events/sender.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/replication/controller/scheme_object_event_handlers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/olap_helpers.h>
#include <ydb/core/tx/tx.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/public/lib/value/value.h>

#include <google/protobuf/util/message_differencer.h>

#include <util/generic/algorithm.h>
#include <util/string/printf.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

using TBlockEventEnqueue = TBlockEvents<NSchemeObjectEvents::TEvSchemeObjectEvents::TEvEnqueue>;

void CreateTopicInMetadata(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId) {
    TestCreatePQGroup(runtime, ++txId, "/MyRoot/.metadata", R"(
        Name: "scheme_object_events"
        TotalGroupCount: 1
        PartitionPerTablet: 1
        PQTabletConfig { PartitionConfig { LifetimeSeconds: 3600 } }
    )");
    env.TestWaitNotification(runtime, txId);
}

void CreateEventsTopic(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId) {
    TestMkDir(runtime, ++txId, "/MyRoot", ".metadata");
    env.TestWaitNotification(runtime, txId);
    CreateTopicInMetadata(runtime, env, txId);
}

void ReplaceEventsTopic(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId) {
    TestDropPQGroup(runtime, ++txId, "/MyRoot/.metadata", "scheme_object_events");
    env.TestWaitNotification(runtime, txId);
    CreateTopicInMetadata(runtime, env, txId);
}

void CreateRootDir(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId, const TString& name) {
    TestMkDir(runtime, ++txId, "/MyRoot", name);
    env.TestWaitNotification(runtime, txId);
}

TVector<NKikimrSchemeObjectEvents::TEvent> ReadEventsOutbox(TTestActorRuntime& runtime,
        const NSchemeObjectEvents::TEventTopicIdentity& constraintTopic = {}) {
    const auto result = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, R"(
        (
            (let range '('('SeqNo (Null) (Void))))
            (let fields '('SeqNo 'Body 'DomainOwnerId 'DomainLocalId 'TopicOwnerId 'TopicLocalId))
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
        if (constraintTopic && event.HasColumnConstraintsChanged()) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(rows[i]["DomainOwnerId"]), constraintTopic.Domain.OwnerId);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(rows[i]["DomainLocalId"]), constraintTopic.Domain.LocalPathId);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(rows[i]["TopicOwnerId"]), constraintTopic.Topic.OwnerId);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(rows[i]["TopicLocalId"]), constraintTopic.Topic.LocalPathId);
        }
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

void CreateValidationStream(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId, bool sequenceIdentity) {
    TestCreateCdcStream(runtime, ++txId, "/MyRoot", Sprintf(R"(
        TableName: "Table"
        StreamDescription {
            Name: "Stream"
            Mode: ECdcStreamModeUpdate
            Format: ECdcStreamFormatJson
            SchemaChanges: true
            UserAttributes { Key: "__async_replication" Value: '{"supports_column_constraint_barriers":true%s}' }
        }
    )", sequenceIdentity ? R"(,"supports_sequence_path_id":true)" : ""));
    env.TestWaitNotification(runtime, txId);
}

void CreateReplicatedTableForValidation(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId, bool sequenceIdentity = false) {
    runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationColumnConstraints(true);
    CreateEventsTopic(runtime, env, txId);
    TestCreateTable(runtime, ++txId, "/MyRoot", R"(
        Name: "Table"
        Columns { Name: "key" Type: "Uint32" }
        Columns { Name: "value" Type: "Utf8" }
        Columns { Name: "other" Type: "Utf8" }
        KeyColumnNames: ["key"]
    )");
    env.TestWaitNotification(runtime, txId);
    CreateValidationStream(runtime, env, txId, sequenceIdentity);
}

void CheckPendingValidationAfterRestart(bool beforeValidation, bool oldStream) {
    // given
    TTestBasicRuntime runtime;
    TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
    TBlockEventEnqueue blockedEnqueue(runtime);
    ui64 txId = 100;
    CreateReplicatedTableForValidation(runtime, env, txId);
    UNIT_ASSERT(!blockedEnqueue.empty());
    const auto topic = blockedEnqueue.front()->Get()->Records.front().Destination;
    UNIT_ASSERT(topic);
    TBlockEvents<TEvTx> pendingAlter(runtime, [&](const auto& ev) {
        for (const auto& tx : ev->Get()->Record.GetTransaction()) {
            for (const auto& column : tx.GetAlterTable().GetColumns()) {
                if (column.HasSetNotNullInProgress() && column.GetSetNotNullInProgress() == beforeValidation) {
                    return true;
                }
            }
        }
        return false;
    });
    const auto operationId = ++txId;
    const auto accepted = TestSetColumnConstraint(runtime, operationId, TTestTxConfig::SchemeShard,
        "/MyRoot", "/MyRoot/Table", {"value"});
    UNIT_ASSERT_VALUES_EQUAL_C(accepted.GetStatus(), Ydb::StatusIds::SUCCESS, accepted.ShortDebugString());
    runtime.WaitFor("internal SET NOT NULL alter", [&] { return !pendingAlter.empty(); }, TDuration::Seconds(30));
    pendingAlter.Stop();

    // when
    runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationColumnConstraints(false);
    if (oldStream) {
        ReplaceEventsTopic(runtime, env, txId);
        const auto stream = DescribePrivatePath(runtime, "/MyRoot/Table/Stream");
        LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, Sprintf(R"((
            (let key '('('PathId (Uint64 '%lu)) '('AttrName (Utf8 '__async_replication))))
            (let value '('('AttrValue (Utf8 '"{\"supports_column_constraints\":true}"))))
            (return (AsList (UpdateRow 'UserAttributes key value)))
        ))", stream.GetPathDescription().GetSelf().GetPathId()));
    } else {
        runtime.GetAppData().FeatureFlags.SetEnableSchemeObjectEvents(false);
    }
    TBlockEvents<TEvDataShard::TEvValidateRowConditionRequest> validation(runtime);
    RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
    if (beforeValidation) {
        runtime.WaitFor("resumed validation", [&] { return !validation.empty(); }, TDuration::Seconds(30));
        const auto table = DescribePath(runtime, "/MyRoot/Table").GetPathDescription().GetTable();
        UNIT_ASSERT(AnyOf(table.GetColumns(), [](const auto& column) {
            return column.GetName() == "value" && column.GetSetNotNullInProgress();
        }));
    }
    validation.Stop().Unblock();
    env.TestWaitNotification(runtime, operationId, TTestTxConfig::SchemeShard);

    // then
    const auto table = DescribePath(runtime, "/MyRoot/Table").GetPathDescription().GetTable();
    UNIT_ASSERT(AnyOf(table.GetColumns(), [](const auto& column) {
        return column.GetName() == "value" && column.GetNotNull() && !column.GetSetNotNullInProgress();
    }));
    size_t changes = 0;
    for (const auto& event : ReadEventsOutbox(runtime, topic)) {
        if (event.HasColumnConstraintsChanged()) {
            ++changes;
            const auto& change = event.GetColumnConstraintsChanged();
            UNIT_ASSERT(change.GetBarrierTxId());
            if (!beforeValidation) {
                UNIT_ASSERT_VALUES_EQUAL(change.GetBarrierTxId(), pendingAlter.front()->Get()->Record.GetTxId());
            }
            UNIT_ASSERT(change.GetValidateNotNull());
            UNIT_ASSERT_VALUES_EQUAL(change.ColumnsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(change.GetColumns(0).GetName(), "value");
            UNIT_ASSERT(change.GetColumns(0).GetNotNull());
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(changes, 1);
    if (oldStream) {
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/Stream"), {
            NLs::UserAttrsHas({{"__async_replication", R"({"supports_column_constraints":true})"}}),
        });
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationColumnConstraints(true);
    }
    const auto refused = TestSetColumnConstraint(runtime, ++txId, TTestTxConfig::SchemeShard,
        "/MyRoot", "/MyRoot/Table", {"other"});
    UNIT_ASSERT_VALUES_EQUAL_C(refused.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED, refused.ShortDebugString());
    UNIT_ASSERT_VALUES_EQUAL(refused.IssuesSize(), 1);
    UNIT_ASSERT_STRING_CONTAINS(refused.GetIssues(0).message(), "Cannot alter column defaults or NOT NULL");
}

}

Y_UNIT_TEST_SUITE(TSchemeShardSchemeObjectEventsTest) {

    Y_UNIT_TEST(RejectedColumnTableStatisticsDoNotConsumeOutboxSequence) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        TBlockEventEnqueue blockedEnqueue(runtime);
        TControlWrapper maxCommitRedoMB;
        TControlBoard::RegisterSharedControl(maxCommitRedoMB, runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        maxCommitRedoMB.Reset(200, 1, 4096);
        ui64 txId = 100;
        CreateEventsTopic(runtime, env, txId);
        CreateTestTable(runtime, ++txId, "/MyRoot", true);
        env.TestWaitNotification(runtime, txId);
        const TString alter = R"(
            Name: "TestTable"
            UpsertMultiColumnStatistics { Name: "data_stats" ColumnNames: "data" Types: COUNT_MIN_SKETCH }
        )";

        // when
        maxCommitRedoMB = 1;
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", alter,
            {{NKikimrScheme::StatusSchemeError, "local tx commit redo size generated by IgniteOperation() is more than allowed limit"}});
        maxCommitRedoMB = 200;
        TestAlterColumnTable(runtime, ++txId, "/MyRoot", alter, {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        // then
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2);
        UNIT_ASSERT(events.front().HasColumnTableCreated());
        UNIT_ASSERT(events.back().HasColumnTableAltered());
        UNIT_ASSERT_VALUES_EQUAL(events.back().GetSeqNo(), events.front().GetSeqNo() + 1);
        UNIT_ASSERT_VALUES_EQUAL(events.back().GetColumnTableAltered().UpsertStatisticsSize(), 1);
    }

    Y_UNIT_TEST_FLAGS(ResumePendingNotNullAfterRestart, BeforeValidation, OldStream) {
        CheckPendingValidationAfterRestart(BeforeValidation, OldStream);
    }

    Y_UNIT_TEST(LegacyConstraintStreamRejectsUnboundSequence) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        CreateReplicatedTableForValidation(runtime, env, txId);
        TestCreateSequence(runtime, ++txId, "/MyRoot", R"(Name: "seq")");
        env.TestWaitNotification(runtime, txId);

        // when
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "counter" Type: "Int64" DefaultFromSequence: "/MyRoot/seq" }
        )", {{NKikimrScheme::StatusPreconditionFailed, "sequence identity support"}});

        // then
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns {
                Name: "value"
                DefaultFromLiteral { type { type_id: UTF8 } value { text_value: "changed" } }
            }
        )");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(RejectOtherTableSequenceAndProtectLegacyReference) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationColumnConstraints(true);
        ui64 txId = 100;
        CreateEventsTopic(runtime, env, txId);
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "OtherTable"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "serial" Type: "Int64" DefaultFromSequence: "seq" }
                KeyColumnNames: ["key"]
            }
            SequenceDescription { Name: "seq" }
        )");
        env.TestWaitNotification(runtime, txId);
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Int64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "legacy" Type: "Int64" DefaultFromSequence: "/MyRoot/OtherTable/seq" }
        )");
        env.TestWaitNotification(runtime, txId);
        CreateValidationStream(runtime, env, txId, true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        // when
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "counter" Type: "Int64" DefaultFromSequence: "/MyRoot/OtherTable/seq" }
        )", {{NKikimrScheme::StatusPreconditionFailed, "standalone sequence"}});
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "value" DefaultFromSequence: "/MyRoot/OtherTable/seq" }
        )", {{NKikimrScheme::StatusPreconditionFailed, "standalone sequence"}});

        // then
        TestDropSequence(runtime, ++txId, "/MyRoot/OtherTable", "seq", {NKikimrScheme::StatusPreconditionFailed});
        TestMoveSequence(runtime, ++txId, "/MyRoot/OtherTable/seq", "/MyRoot/replaced",
            {NKikimrScheme::StatusPreconditionFailed});
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "OtherTable"
            DropColumns { Name: "serial" }
        )", {{NKikimrScheme::StatusPreconditionFailed, "default for a replicated column"}});
        TestLs(runtime, "/MyRoot/OtherTable/seq", TDescribeOptionsBuilder().SetShowPrivateTable(true), NLs::PathExist);
    }

    Y_UNIT_TEST(SequenceDefaultKeepsGenerationFromProposalThroughRestart) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        TBlockEventEnqueue enqueue(runtime);
        ui64 txId = 100;
        CreateReplicatedTableForValidation(runtime, env, txId, true);
        TestCreateSequence(runtime, ++txId, "/MyRoot", R"(Name: "seq")");
        env.TestWaitNotification(runtime, txId);
        const auto sequence = DescribeSelf(runtime, "/MyRoot/seq");
        const ui64 alterId = ++txId;
        TBlockEvents<TEvDataShard::TEvProposeTransaction> proposals(runtime, [alterId](const auto& ev) {
            return ev->Get()->Record.GetTxId() == alterId;
        });

        // when
        TestAlterTable(runtime, alterId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "counter" Type: "Int64" DefaultFromSequence: "/MyRoot/seq" }
        )");
        runtime.WaitFor("accepted sequence default", [&] { return !proposals.empty(); });
        TestDropSequence(runtime, ++txId, "/MyRoot", "seq", {NKikimrScheme::StatusPreconditionFailed});
        TestMoveSequence(runtime, ++txId, "/MyRoot/seq", "/MyRoot/replaced", {NKikimrScheme::StatusPreconditionFailed});
        proposals.Stop();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.TestWaitNotification(runtime, alterId);

        // then
        TestDropSequence(runtime, ++txId, "/MyRoot", "seq", {NKikimrScheme::StatusPreconditionFailed});
        const auto events = ReadEventsOutbox(runtime);
        const auto* event = FindIfPtr(events, [alterId](const auto& item) {
            return item.GetColumnConstraintsChanged().GetBarrierTxId() == alterId;
        });
        UNIT_ASSERT(event);
        const auto& change = event->GetColumnConstraintsChanged();
        UNIT_ASSERT_VALUES_EQUAL(change.ColumnsSize(), 1);
        const auto& column = change.GetColumns(0);
        UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromSequence(), "/MyRoot/seq");
        UNIT_ASSERT_VALUES_EQUAL(column.GetSequencePathId().GetOwnerId(), sequence.GetSchemeshardId());
        UNIT_ASSERT_VALUES_EQUAL(column.GetSequencePathId().GetLocalId(), sequence.GetPathId());

        const ui64 dropColumnId = ++txId;
        TestAlterTable(runtime, dropColumnId, "/MyRoot", R"(
            Name: "Table"
            DropColumns { Name: "counter" }
        )");
        env.TestWaitNotification(runtime, dropColumnId);
        TestDropSequence(runtime, ++txId, "/MyRoot", "seq");
        env.TestWaitNotification(runtime, txId);
        const auto after = ReadEventsOutbox(runtime);
        const auto* release = FindIfPtr(after, [dropColumnId](const auto& item) {
            return item.GetColumnConstraintsChanged().GetBarrierTxId() == dropColumnId;
        });
        UNIT_ASSERT(release);
        const auto& dropped = release->GetColumnConstraintsChanged();
        UNIT_ASSERT_VALUES_EQUAL(dropped.ColumnsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(dropped.GetColumns(0).GetName(), "counter");
        UNIT_ASSERT(dropped.GetColumns(0).GetDropSequenceColumn());
        UNIT_ASSERT(AnyOf(after, [&](const auto& item) {
            return item.HasSequenceDropped() && item.GetSeqNo() > release->GetSeqNo();
        }));
    }

    Y_UNIT_TEST_FLAG(AlterDefaultKeepsAcceptedTopic, DropDefault) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        TBlockEventEnqueue enqueue(runtime);
        ui64 txId = 100;
        CreateReplicatedTableForValidation(runtime, env, txId);
        UNIT_ASSERT(!enqueue.empty());
        const auto topic = enqueue.front()->Get()->Records.front().Destination;
        UNIT_ASSERT(topic);
        const TString setDefault = R"(
            Name: "Table"
            Columns {
                Name: "value"
                DefaultFromLiteral {
                    type { type_id: UTF8 }
                    value { text_value: "changed" }
                }
            }
        )";
        const TString dropDefault = R"(
            Name: "Table"
            Columns { Name: "value" EmptyDefault: NULL_VALUE }
        )";
        if (DropDefault) {
            TestAlterTable(runtime, ++txId, "/MyRoot", setDefault);
            env.TestWaitNotification(runtime, txId);
        }

        // when
        const ui64 alterId = ++txId;
        TBlockEvents<TEvDataShard::TEvProposeTransaction> proposals(runtime, [alterId](const auto& ev) {
            return ev->Get()->Record.GetTxId() == alterId;
        });
        TestAlterTable(runtime, alterId, "/MyRoot", DropDefault ? dropDefault : setDefault);
        runtime.WaitFor("accepted default alteration", [&] { return !proposals.empty(); });
        ReplaceEventsTopic(runtime, env, txId);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeObjectEvents(false);
        proposals.Stop();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.TestWaitNotification(runtime, alterId);

        // then
        size_t changes = 0;
        for (const auto& event : ReadEventsOutbox(runtime, topic)) {
            if (!event.HasColumnConstraintsChanged() || event.GetColumnConstraintsChanged().GetBarrierTxId() != alterId) {
                continue;
            }
            ++changes;
            const auto& change = event.GetColumnConstraintsChanged();
            UNIT_ASSERT_VALUES_EQUAL(change.ColumnsSize(), 1);
            const auto& column = change.GetColumns(0);
            UNIT_ASSERT_VALUES_EQUAL(column.GetName(), "value");
            if (DropDefault) {
                UNIT_ASSERT(column.GetDropDefault());
            } else {
                UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromLiteral().value().text_value(), "changed");
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(changes, 1);
    }

    Y_UNIT_TEST_FLAG(ColumnBuildKeepsAcceptedTopicThroughFinalize, BeforeAlter) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true).EnableAddColumsWithDefaults(true));
        TBlockEventEnqueue enqueue(runtime);
        ui64 txId = 100;
        CreateReplicatedTableForValidation(runtime, env, txId);
        UNIT_ASSERT(!enqueue.empty());
        const auto topic = enqueue.front()->Get()->Records.front().Destination;
        UNIT_ASSERT(topic);
        WriteRow(runtime, ++txId, "/MyRoot/Table", 0, 7, "before");
        const ui64 buildId = ++txId;
        const auto applyBuild = [buildId](const auto& ev) {
            return AnyOf(ev->Get()->Record.GetTransaction(), [buildId](const auto& tx) {
                return tx.GetApplyIndexBuild().GetBuildIndexId() == buildId;
            });
        };
        TBlockEvents<TEvTx> pending(runtime, [&](const auto& ev) {
            if (!BeforeAlter) {
                return applyBuild(ev);
            }
            return AnyOf(ev->Get()->Record.GetTransaction(), [](const auto& tx) {
                return AnyOf(tx.GetAlterTable().GetColumns(), [](const auto& column) {
                    return column.GetIsBuildInProgress();
                });
            });
        });
        Ydb::TypedValue literal;
        literal.mutable_type()->set_type_id(Ydb::Type::UINT32);
        literal.mutable_value()->set_uint32_value(42);
        TestBuildColumn(runtime, buildId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "extra", literal);
        runtime.WaitFor("pending column build", [&] { return !pending.empty(); });

        // when
        ReplaceEventsTopic(runtime, env, txId);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeObjectEvents(false);
        runtime.GetAppData().FeatureFlags.SetEnableAsyncReplicationColumnConstraints(false);
        pending.Stop();
        TBlockEvents<TEvTx> apply(runtime, applyBuild);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("resumed column build", [&] { return !apply.empty(); });
        const ui64 finalizeId = apply.front()->Get()->Record.GetTxId();
        TBlockEvents<TEvDataShard::TEvProposeTransaction> proposals(runtime, [finalizeId](const auto& ev) {
            return ev->Get()->Record.GetTxId() == finalizeId;
        });
        apply.Stop().Unblock();
        runtime.WaitFor("accepted column build finalization", [&] { return !proposals.empty(); });
        proposals.Stop();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.TestWaitNotification(runtime, buildId);

        // then
        const auto finished = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(finished.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        size_t changes = 0;
        for (const auto& event : ReadEventsOutbox(runtime, topic)) {
            if (!event.HasColumnConstraintsChanged()) {
                continue;
            }
            ++changes;
            const auto& change = event.GetColumnConstraintsChanged();
            UNIT_ASSERT_VALUES_EQUAL(change.GetBarrierTxId(), finalizeId);
            UNIT_ASSERT(change.GetBackfill());
            UNIT_ASSERT_VALUES_EQUAL(change.ColumnsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(change.GetColumns(0).GetName(), "extra");
            UNIT_ASSERT_VALUES_EQUAL(change.GetColumns(0).GetDefaultFromLiteral().value().uint32_value(), 42);
        }
        UNIT_ASSERT_VALUES_EQUAL(changes, 1);
    }

    Y_UNIT_TEST(RejectNotNullBeforeValidationWithMixedStreams) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        TBlockEventEnqueue blockedEnqueue(runtime);
        ui64 txId = 100;
        CreateReplicatedTableForValidation(runtime, env, txId);
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
                Name: "LegacyStream"
                Mode: ECdcStreamModeKeysOnly
                Format: ECdcStreamFormatProto
                UserAttributes { Key: "__async_replication" Value: "{}" }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // when
        const auto result = TestSetColumnConstraint(runtime, ++txId, TTestTxConfig::SchemeShard,
            "/MyRoot", "/MyRoot/Table", {"value"});

        // then
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED, result.ShortDebugString());
        TestCheckColumnsNotNull(runtime, "/MyRoot/Table", {{"value", false}});
    }

    Y_UNIT_TEST(ManagedDatabaseSnapshotReplaysUnconfirmedSettingsAfterReboot) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true).EnableAlterDatabase(true));
        runtime.GetAppData().ReplicationConfig.AddDatabaseMappings()->SetSourceDirectory("/MyRoot/dbsrc");
        runtime.GetAppData().AdministrationAllowedSIDs = {"admin@builtin"};
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TBlockEvents<NConsole::TEvConsole::TEvPublishDatabaseAlterRequest> blocked(runtime);
        ui64 txId = 100;
        const auto propose = [&](TEvTx* request, bool replica) {
            if (replica) {
                request->Record.SetUserToken(NACLib::TUserToken("admin@builtin", {}).SerializeAsString());
                request->Record.SetOwner("admin@builtin");
                NSchemeObjectEvents::SetDatabaseReplicationOwner(*request->Record.MutableTransaction(0), "mirror:1");
            }
            AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
            TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);
            env.TestWaitNotification(runtime, txId);
        };
        for (const bool replica : {false, true}) {
            const TString name = replica ? "dbdst" : "dbsrc";
            CreateRootDir(runtime, env, txId, name);
            const TString parent = "/MyRoot/" + name;
            propose(CreateExtSubDomainRequest(++txId, parent, R"(Name: "tenant")"), replica);
            propose(AlterExtSubDomainRequest(++txId, parent, R"(
                Name: "tenant" PlanResolution: 50 Coordinators: 1 Mediators: 1
                TimeCastBucketsPerMediator: 2 ExternalSchemeShard: true
                StoragePools { Name: "pool:hdd" Kind: "hdd" }
            )"), replica);
        }
        TestAlterExtSubDomain(runtime, ++txId, "/MyRoot/dbsrc", R"(
            Name: "tenant" SchemeLimits { MaxPaths: 1234567 MaxChildrenInDir: 12345 }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto snapshot = [&]() -> const NKikimrConsole::TPublishDatabaseAlterRequest* {
            for (const auto& ev : blocked) {
                const auto& record = ev.Get()->Get()->Record;
                NKikimrSchemeObjectEvents::TDatabaseAltered settings;
                if (record.GetDatabase() == "/MyRoot/dbsrc/tenant" && record.HasChange()
                    && settings.ParseFromString(record.GetChange()) && settings.GetMaxPaths() == 1234567)
                {
                    return &record;
                }
            }
            return nullptr;
        };
        runtime.WaitFor("unacknowledged database settings", [&] { return snapshot() != nullptr; });
        const auto before = *snapshot();

        // when
        blocked.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("database settings recovered from SchemeShard", [&] { return snapshot() != nullptr; });
        const auto after = *snapshot();
        UNIT_ASSERT_VALUES_EQUAL(after.GetVersion(), before.GetVersion());
        UNIT_ASSERT_VALUES_EQUAL(after.GetSettingsVersion(), before.GetSettingsVersion());
        UNIT_ASSERT_VALUES_EQUAL(after.GetChange(), before.GetChange());
        UNIT_ASSERT_VALUES_EQUAL(TPathId::FromProto(after.GetDatabaseId()), TPathId::FromProto(before.GetDatabaseId()));
        NKikimrSchemeObjectEvents::TDatabaseAltered settings;
        UNIT_ASSERT(settings.ParseFromString(after.GetChange()));
        UNIT_ASSERT(settings.HasMaxShards() && settings.HasMaxShardsInPath() && settings.HasTablesMetricsLevel());
        const NSchemeObjectEvents::TPathKey key{TPathId::FromProto(after.GetDatabaseId()), after.GetDatabase(), 0,
            NKikimrSchemeOp::EPathTypeExtSubDomain};
        const auto event = NSchemeObjectEvents::MakeEvent(key, after.GetSettingsVersion(), settings);
        const auto* handler = NReplication::NController::FindSchemeObjectEventHandler(event.GetChangeCase());
        UNIT_ASSERT(handler);
        const TString target = "/MyRoot/dbdst/tenant";
        const auto dst = DescribePath(runtime, target);
        auto request = MakeHolder<TEvTx>(++txId, TTestTxConfig::SchemeShard);
        *request->Record.AddTransaction() = std::get<NKikimrSchemeOp::TModifyScheme>(
            handler->BuildOperation(event, target, dst.GetPathDescription()));
        propose(request.Release(), true);

        // then
        const auto applied = DescribePath(runtime, target);
        const auto& limits = applied.GetPathDescription().GetDomainDescription().GetSchemeLimits();
        UNIT_ASSERT_VALUES_EQUAL(limits.GetMaxPaths(), 1234567);
        UNIT_ASSERT_VALUES_EQUAL(limits.GetMaxChildrenInDir(), 12345);
        UNIT_ASSERT_VALUES_EQUAL(limits.GetMaxShards(), settings.GetMaxShards());
        UNIT_ASSERT_VALUES_EQUAL(limits.GetMaxShardsInPath(), settings.GetMaxShardsInPath());
    }

    Y_UNIT_TEST_FLAG(PrimaryKeyEventSurvivesDisabledSender, Reboot) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true).EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue blockedEnqueue(runtime);
        CreateEventsTopic(runtime, env, txId);
        const auto eventsTopic = DescribeSelf(runtime, "/MyRoot/.metadata/scheme_object_events");
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
                Name: "Stream" Mode: ECdcStreamModeUpdate Format: ECdcStreamFormatJson SchemaChanges: true
                UserAttributes {
                    Key: "__async_replication"
                    Value: '{"id":"1","path":"/Root/replica","supports_primary_key_extension":true}'
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto streamTxId = txId;
        const auto alterConsumer = [&](std::optional<ui64> readyFor, auto expected) {
            const auto desc = DescribePrivatePath(runtime, "/MyRoot/Table/Stream/streamImpl").GetPathDescription();
            auto* request = AlterPQGroupRequest(++txId, "/MyRoot/Table/Stream", R"(Name: "streamImpl")");
            auto& tx = *request->Record.MutableTransaction(0);
            tx.SetAllowAccessToPrivatePaths(true);
            auto& config = *tx.MutableAlterPersQueueGroup()->MutablePQTabletConfig();
            config = desc.GetPersQueueGroup().GetPQTabletConfig();
            config.ClearPartitionKeySchema();
            if (readyFor) {
                UNIT_ASSERT_VALUES_EQUAL(config.ConsumersSize(), 1);
                UNIT_ASSERT(config.GetConsumers(0).HasReplicaSchemaReadyFor());
                config.MutableConsumers(0)->SetReplicaSchemaReadyFor(*readyFor);
            } else {
                config.AddConsumers()->SetName("replicationConsumer");
            }
            AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
            TestModificationResult(runtime, txId, expected);
            if (expected == NKikimrScheme::StatusAccepted) {
                env.TestWaitNotification(runtime, txId);
            }
        };
        const TString extension = R"(
            Name: "Table"
            Columns { Name: "suffix" Type: "Uint64" }
            KeyColumnNames: ["key", "suffix"]
        )";
        alterConsumer(std::nullopt, NKikimrScheme::StatusAccepted);
        TestAlterTable(runtime, ++txId, "/MyRoot", extension, {NKikimrScheme::StatusPreconditionFailed});
        alterConsumer(streamTxId - 1, NKikimrScheme::StatusPreconditionFailed);
        TestAlterTable(runtime, ++txId, "/MyRoot", extension, {NKikimrScheme::StatusPreconditionFailed});
        alterConsumer(streamTxId, NKikimrScheme::StatusAccepted);
        alterConsumer(streamTxId, NKikimrScheme::StatusAccepted);

        // when
        TBlockEvents<TEvDataShard::TEvProposeTransaction> proposals(runtime, [](const auto& event) {
            return event->Get()->Record.GetTxKind() == NKikimrTxDataShard::TX_KIND_SCHEME;
        });
        TestAlterTable(runtime, ++txId, "/MyRoot", extension);
        runtime.WaitFor("primary key proposal", [&] { return !proposals.empty(); });
        runtime.GetAppData().FeatureFlags.SetEnableSchemeObjectEvents(false);
        if (Reboot) {
            proposals.Stop();
            proposals.clear();
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        } else {
            proposals.Stop().Unblock();
        }
        env.TestWaitNotification(runtime, txId);

        // then
        const auto result = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, R"(
            (
                (let range '('('SeqNo (Null) (Void))))
                (let fields '('Body 'TopicOwnerId 'TopicLocalId))
                (return (AsList (SetResult 'Result (SelectRange 'SchemeObjectEventsOutbox range fields '()))))
            )
        )");
        const auto rows = NClient::TValue::Create(result)["Result"]["List"];
        size_t extensions = 0;
        for (int i = 0; i < static_cast<int>(rows.Size()); ++i) {
            NKikimrSchemeObjectEvents::TEvent event;
            UNIT_ASSERT(event.ParseFromString(TString(rows[i]["Body"])));
            if (event.HasPrimaryKeyExtended()) {
                ++extensions;
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(rows[i]["TopicOwnerId"]), eventsTopic.GetSchemeshardId());
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(rows[i]["TopicLocalId"]), eventsTopic.GetPathId());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(extensions, 1u);
    }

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

    Y_UNIT_TEST(RestoredDropCannotCrossTopicGeneration) {
        using TEvents = NSchemeObjectEvents::TEvSchemeObjectEvents;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue enqueue(runtime);
        TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> writes(runtime);
        TBlockEvents<TEvents::TEvDelivered> rejected(runtime, [](const auto& ev) { return ev->Get()->Rejected; });

        CreateRootDir(runtime, env, txId, "Old");
        CreateEventsTopic(runtime, env, txId);
        DropRootDir(runtime, env, txId, "Old");
        ReplaceEventsTopic(runtime, env, txId);
        CreateRootDir(runtime, env, txId, "New");
        UNIT_ASSERT_VALUES_EQUAL(enqueue.size(), 2);
        const auto old = enqueue.front()->Get()->Records.front().Destination;
        const auto current = enqueue.back()->Get()->Records.front().Destination;
        UNIT_ASSERT(old && current && old.Domain == current.Domain && old.Topic != current.Topic);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("restore two topic generations", [&] { return !rejected.empty() && !writes.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(rejected.front()->Get()->SeqNos.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(rejected.front()->Get()->SeqNos.front(), 1);
        const auto& write = writes.front()->Get()->Record.GetPartitionRequest();
        UNIT_ASSERT_VALUES_EQUAL(write.CmdWriteSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(write.GetCmdWrite(0).GetSeqNo(), 2);

        rejected.Unblock();
        writes.Stop().Unblock();
        env.SimulateSleep(runtime, TDuration::Seconds(2));
        const auto rows = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
        UNIT_ASSERT(rows.front().HasDirectoryDropped());
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.SimulateSleep(runtime, TDuration::Seconds(2));
        UNIT_ASSERT(rejected.empty());
        UNIT_ASSERT_VALUES_EQUAL(ReadEventsOutbox(runtime).size(), 1);
    }

    Y_UNIT_TEST(ReplacementDoesNotReuseLiveWriter) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> writes(runtime);
        CreateEventsTopic(runtime, env, txId);
        CreateRootDir(runtime, env, txId, "First");
        runtime.WaitFor("initial topic writer", [&] { return !writes.empty(); });
        const auto oldWriter = writes.front()->GetRecipientRewrite();
        writes.Unblock();
        env.SimulateSleep(runtime, TDuration::Seconds(2));
        UNIT_ASSERT(ReadEventsOutbox(runtime).empty());

        TBlockEvents<NPQ::TEvPartitionWriter::TEvDisconnected> disconnected(runtime,
            [oldWriter](const auto& ev) { return ev->Sender == oldWriter; });
        ReplaceEventsTopic(runtime, env, txId);
        CreateRootDir(runtime, env, txId, "Second");
        runtime.WaitFor("new topic writer", [&] { return !writes.empty(); });
        UNIT_ASSERT(writes.front()->GetRecipientRewrite() != oldWriter);
        UNIT_ASSERT_VALUES_EQUAL(writes.front()->Get()->Record.GetPartitionRequest().GetCmdWrite(0).GetSeqNo(), 2);
        disconnected.Stop().Unblock();
        writes.Stop().Unblock();
        env.SimulateSleep(runtime, TDuration::Seconds(2));
        UNIT_ASSERT(ReadEventsOutbox(runtime).empty());
    }

    Y_UNIT_TEST(UnknownOrForeignDestinationNeverReachesWriter) {
        using TEvents = NSchemeObjectEvents::TEvSchemeObjectEvents;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        CreateEventsTopic(runtime, env, txId);
        const TString path = "/MyRoot/.metadata/scheme_object_events";
        const auto topic = DescribeSelf(runtime, path);
        const auto owner = runtime.AllocateEdgeActor();
        TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> writes(runtime);
        const NSchemeObjectEvents::TEventTopicIdentity foreign{
            TPathId(17, 18), TPathId(topic.GetSchemeshardId(), topic.GetPathId())};
        runtime.Register(NSchemeObjectEvents::CreateEventSender(owner, 101, path, {
            {1, "legacy"}, {2, "foreign", foreign},
        }));
        for (ui64 seqNo : {1ul, 2ul}) {
            const auto response = runtime.GrabEdgeEventRethrow<TEvents::TEvDelivered>(owner);
            UNIT_ASSERT(response->Get()->Rejected);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->SeqNos.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->SeqNos.front(), seqNo);
        }
        UNIT_ASSERT(writes.empty());
    }

    Y_UNIT_TEST(KesusRestartRejectsOldResourceDropBeforeWaitingForNode) {
        using TEvents = NSchemeObjectEvents::TEvSchemeObjectEvents;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue enqueue(runtime);
        CreateEventsTopic(runtime, env, txId);
        TestCreateKesus(runtime, ++txId, "/MyRoot", R"(Name: "Coord")");
        env.TestWaitNotification(runtime, txId);
        const auto tablet = DescribePath(runtime, "/MyRoot/Coord").GetPathDescription().GetKesus().GetKesusTabletId();
        UNIT_ASSERT(tablet);
        UNIT_ASSERT_VALUES_EQUAL(enqueue.size(), 1);
        const auto destination = enqueue.front()->Get()->Records.front().Destination;
        const auto edge = runtime.AllocateEdgeActor();
        auto add = MakeHolder<NKesus::TEvKesus::TEvAddQuoterResource>();
        add->Record.MutableResource()->SetResourcePath("limit");
        add->Record.MutableResource()->MutableHierarchicalDRRResourceConfig()->SetMaxUnitsPerSecond(10);
        runtime.SendToPipe(tablet, edge, add.Release(), 0, GetPipeConfigWithRetries());
        const auto added = runtime.GrabEdgeEventRethrow<NKesus::TEvKesus::TEvAddQuoterResourceResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL(added->Get()->Record.GetError().GetStatus(), Ydb::StatusIds::SUCCESS);
        auto drop = MakeHolder<NKesus::TEvKesus::TEvDeleteQuoterResource>();
        drop->Record.SetResourcePath("limit");
        runtime.SendToPipe(tablet, edge, drop.Release(), 0, GetPipeConfigWithRetries());
        const auto dropped = runtime.GrabEdgeEventRethrow<NKesus::TEvKesus::TEvDeleteQuoterResourceResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL(dropped->Get()->Record.GetError().GetStatus(), Ydb::StatusIds::SUCCESS);
        runtime.WaitFor("queued resource events", [&] { return enqueue.size() >= 3; });
        const auto& record = enqueue.back()->Get()->Records.front();
        UNIT_ASSERT(record.Destination == destination);
        NKikimrSchemeObjectEvents::TEvent event;
        UNIT_ASSERT(event.ParseFromString(record.Body));
        UNIT_ASSERT(event.HasRateLimiterResourceDropped());
        UNIT_ASSERT_VALUES_EQUAL(event.GetProducerId(), tablet);

        ReplaceEventsTopic(runtime, env, txId);
        TBlockEvents<TEvents::TEvDelivered> rejected(runtime, [](const auto& ev) { return ev->Get()->Rejected; });
        TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> writes(runtime);
        RebootTablet(runtime, tablet, runtime.AllocateEdgeActor());
        runtime.WaitFor("quarantine old resource events", [&] { return !rejected.empty(); });
        const auto& seqNos = rejected.front()->Get()->SeqNos;
        UNIT_ASSERT_VALUES_EQUAL(seqNos.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(seqNos.front(), 1);
        UNIT_ASSERT_VALUES_EQUAL(seqNos.back(), 2);
        UNIT_ASSERT(writes.empty());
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

    enum class ETruncateInterruption {
        DisableEvents,
        DropTopic,
        ReplaceTopic,
    };

    void CheckTruncateAfterAcceptance(ETruncateInterruption interruption) {
        // given
        using TEvents = NSchemeObjectEvents::TEvSchemeObjectEvents;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableProtoSourceIdInfo(true).EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
                Name: "Stream"
                Mode: ECdcStreamModeUpdate
                Format: ECdcStreamFormatJson
                SchemaChanges: true
                UserAttributes { Key: "__async_replication" Value: '{"id":"1","path":"/Root/Replica","supports_truncate":true}' }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestTruncateTable(runtime, ++txId, "/MyRoot", "Table", {NKikimrScheme::StatusPreconditionFailed});
        CreateEventsTopic(runtime, env, txId);
        const auto topic = DescribePrivatePath(runtime, "/MyRoot/.metadata/scheme_object_events").GetPathDescription().GetSelf();
        UNIT_ASSERT(topic.GetPathId());
        const auto version = DescribeSelf(runtime, "/MyRoot/Table").GetVersion().GetTableSchemaVersion();

        // when
        TBlockEventEnqueue enqueue(runtime);
        const ui64 truncateTxId = ++txId;
        TBlockEvents<TEvDataShard::TEvProposeTransaction> proposals(runtime, [truncateTxId](const auto& ev) {
            return ev->Get()->Record.GetTxId() == truncateTxId;
        });
        TestTruncateTable(runtime, truncateTxId, "/MyRoot", "Table");
        runtime.WaitFor("accepted truncate", [&] { return !proposals.empty(); });
        if (interruption == ETruncateInterruption::DisableEvents) {
            runtime.GetAppData().FeatureFlags.SetEnableSchemeObjectEvents(false);
        } else {
            TestDropPQGroup(runtime, ++txId, "/MyRoot/.metadata", "scheme_object_events");
            env.TestWaitNotification(runtime, txId);
            if (interruption == ETruncateInterruption::ReplaceTopic) {
                CreateTopicInMetadata(runtime, env, txId);
            }
        }
        proposals.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("restored truncate", [&] { return !proposals.empty(); });
        proposals.Stop().Unblock();
        env.TestWaitNotification(runtime, truncateTxId);

        // then
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1);
        const auto& event = events.front();
        CheckPathEntity(event, DescribeSelf(runtime, "/MyRoot/Table"), "/MyRoot/Table");
        UNIT_ASSERT(event.HasTableTruncated());
        UNIT_ASSERT(event.GetVersion());
        UNIT_ASSERT_VALUES_EQUAL(event.GetTableTruncated().GetBarrierTxId(), truncateTxId);
        UNIT_ASSERT_VALUES_EQUAL(event.GetTableTruncated().GetSourceSchemaVersion(), version + 1);
        if (interruption == ETruncateInterruption::DisableEvents) {
            UNIT_ASSERT(enqueue.empty());
            runtime.GetAppData().FeatureFlags.SetEnableSchemeObjectEvents(true);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(enqueue.size(), 1);
            const auto& destination = enqueue.front()->Get()->Records.front().Destination;
            UNIT_ASSERT(destination);
            UNIT_ASSERT_VALUES_EQUAL(destination.Topic, TPathId(topic.GetSchemeshardId(), topic.GetPathId()));
            if (interruption == ETruncateInterruption::DropTopic) {
                CreateTopicInMetadata(runtime, env, txId);
            }
        }

        TBlockEvents<TEvents::TEvDelivered> delivered(runtime);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("truncate outbox replay", [&] { return !delivered.empty(); });
        const auto& ack = *delivered.front()->Get();
        const bool replaced = interruption != ETruncateInterruption::DisableEvents;
        UNIT_ASSERT_VALUES_EQUAL(ack.Rejected, replaced);
        UNIT_ASSERT_VALUES_EQUAL(ack.SeqNos.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ack.SeqNos.front(), event.GetSeqNo());
        delivered.Stop().Unblock();
        env.SimulateSleep(runtime, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(ReadEventsOutbox(runtime).size(), replaced ? 1 : 0);
    }

    Y_UNIT_TEST(TruncateSurvivesDisabledSenderAtPlan) {
        CheckTruncateAfterAcceptance(ETruncateInterruption::DisableEvents);
    }

    Y_UNIT_TEST(TruncateSurvivesMissingTopicAtPlan) {
        CheckTruncateAfterAcceptance(ETruncateInterruption::DropTopic);
    }

    Y_UNIT_TEST(TruncateKeepsOriginalTopicGenerationAtPlan) {
        CheckTruncateAfterAcceptance(ETruncateInterruption::ReplaceTopic);
    }

    Y_UNIT_TEST(ConditionalChangefeedDropChecksTheGenerationAtPropose) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
                Name: "feed"
                Mode: ECdcStreamModeUpdate
                Format: ECdcStreamFormatJson
                UserAttributes { Key: "label" Value: "current" }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        for (const auto* condition : {
            R"(expected_create_tx_id: 99)",
            R"(expected_table_create_tx_id: 99)",
            R"(expected_attributes { key: "label" value: "former" })",
        }) {
            TestDropCdcStream(runtime, ++txId, "/MyRoot",
                TStringBuilder() << R"(TableName: "Table" DropIf { name: "feed" )" << condition << " }",
                {NKikimrScheme::StatusSuccess});
            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/feed"), {NLs::PathExist});
        }

        TestDropCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            DropIf { name: "feed" expected_table_create_tx_id: 101 expected_create_tx_id: 102
                expected_attributes { key: "label" value: "current" } }
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table/feed"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST(MoveTableRetiresReplicationFeedAndPublishesBothGenerationsAfterReboot) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue enqueue(runtime);
        TBlockEvents<NSchemeObjectEvents::TEvSchemeObjectEvents::TEvDelivered> delivered(runtime);
        CreateEventsTopic(runtime, env, txId);
        CreateRootDir(runtime, env, txId, "dst");
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
                Name: "replication"
                Mode: ECdcStreamModeUpdate
                Format: ECdcStreamFormatJson
                UserAttributes {
                    Key: "__async_replication"
                    Value: "{\"id\":\"1\",\"path\":\"/Dst/Table\",\"table_move_root\":\"/MyRoot\"}"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestUserAttrs(runtime, ++txId, "/MyRoot", "Table", AlterUserAttrs({{"AttrA", "1"}}));
        env.TestWaitNotification(runtime, txId);
        TestModifyACL(runtime, ++txId, "/MyRoot", "Table", MakeGrant("user1@builtin").SerializeAsString(), "user1@builtin");
        const auto src = DescribeSelf(runtime, "/MyRoot/Table");
        const auto before = ReadEventsOutbox(runtime).size();
        UNIT_ASSERT(!enqueue.empty());
        const auto destination = enqueue.front()->Get()->Records.front().Destination;
        UNIT_ASSERT(destination);

        // when
        TBlockEvents<TEvDataShard::TEvProposeTransactionResult> block(runtime);
        TestMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/dst/Moved");
        runtime.WaitFor("move waiting for DataShard", [&] { return !block.empty(); });
        const auto checkPending = [&] {
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {
                NLs::UserAttrsHas({{NSchemeObjectEvents::TableMoveAttribute, ToString(txId)}}),
            });
            UNIT_ASSERT_VALUES_EQUAL(ReadEventsOutbox(runtime).size(), before);
        };
        checkPending();
        runtime.GetAppData().FeatureFlags.SetEnableSchemeObjectEvents(false);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        checkPending();
        block.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        // then
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), {NLs::PathNotExist});
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/dst/Moved/replication"), {NLs::PathNotExist});
        const auto dst = DescribeSelf(runtime, "/MyRoot/dst/Moved");
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT(events.size() >= before + 5);
        UNIT_ASSERT(events[before].HasTableDropped());
        CheckPathEntity(events[before], src, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(events[before].GetEntity().GetPath().GetCreateTxId(), src.GetCreateTxId());
        UNIT_ASSERT(events[before + 1].HasTableCreated());
        CheckPathEntity(events[before + 1], dst, "/MyRoot/dst/Moved");
        UNIT_ASSERT_VALUES_EQUAL(events[before + 1].GetEntity().GetPath().GetCreateTxId(), txId);
        UNIT_ASSERT_UNEQUAL(src.GetPathId(), dst.GetPathId());
        CheckPathEntity(events[before + 2], dst, "/MyRoot/dst/Moved");
        CheckGrantsAltered(events[before + 2], dst, {});
        CheckPathEntity(events[before + 3], dst, "/MyRoot/dst/Moved");
        CheckOwnerAltered(events[before + 3], dst);
        CheckPathEntity(events[before + 4], dst, "/MyRoot/dst/Moved");
        UNIT_ASSERT(events[before + 4].HasUserAttributesAltered());
        UNIT_ASSERT_VALUES_EQUAL(FormatAttributes(events[before + 4].GetUserAttributesAltered().GetAttributes()), "AttrA=1");

        const auto result = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, R"(
            (
                (let range '('('SeqNo (Null) (Void))))
                (let fields '('SeqNo 'DomainOwnerId 'DomainLocalId 'TopicOwnerId 'TopicLocalId))
                (return (AsList
                    (SetResult 'Result (SelectRange 'SchemeObjectEventsOutbox range fields '()))
                ))
            )
        )");
        const auto rows = NClient::TValue::Create(result)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(rows.Size(), events.size());
        for (size_t i = before; i < events.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(rows[i]["DomainOwnerId"]), destination.Domain.OwnerId);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(rows[i]["DomainLocalId"]), destination.Domain.LocalPathId);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(rows[i]["TopicOwnerId"]), destination.Topic.OwnerId);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(rows[i]["TopicLocalId"]), destination.Topic.LocalPathId);
        }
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

    void CheckPublicationAfterReboot(bool resourcePool) {
        using TEvents = NSchemeObjectEvents::TEvSchemeObjectEvents;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue enqueue(runtime);
        TBlockEvents<TEvents::TEvDelivered> delivered(runtime);
        CreateEventsTopic(runtime, env, txId);
        if (resourcePool) {
            TestMkDir(runtime, ++txId, "/MyRoot/.metadata", "workload_manager/pools");
            env.TestWaitNotification(runtime, txId);
            TestCreateResourcePool(runtime, ++txId, "/MyRoot/.metadata/workload_manager/pools", R"(Name: "Reporting")",
                {NKikimrScheme::StatusAccepted});
        } else {
            TestCreateKesus(runtime, ++txId, "/MyRoot", R"(Name: "Coord")");
        }
        env.TestWaitNotification(runtime, txId);
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1);
        UNIT_ASSERT(resourcePool ? events.front().HasResourcePoolCreated() : events.front().HasCoordinationNodeCreated());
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
        runtime.Send(new IEventHandle(enqueue.back()->Sender, enqueue.back()->GetRecipientRewrite(),
            new TEvents::TEvDelivered(TVector<ui64>{events.front().GetSeqNo()})));
        env.SimulateSleep(runtime, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(ReadEventsOutbox(runtime).size(), 1);
        const auto reply = check();
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetLocalId(), pathId.GetLocalId());
    }

    Y_UNIT_TEST(CoordinationNodePublicationPrecedesResourcesAfterReboot) {
        CheckPublicationAfterReboot(false);
    }

    Y_UNIT_TEST(ResourcePoolPublicationPrecedesClassifiersAfterReboot) {
        CheckPublicationAfterReboot(true);
    }

    Y_UNIT_TEST(CoordinationNodeDoesNotRebindOnAlterOrDrop) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue enqueue(runtime);
        CreateEventsTopic(runtime, env, txId);
        TestCreateKesus(runtime, ++txId, "/MyRoot", R"(Name: "Coord")");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(enqueue.size(), 1);
        ReplaceEventsTopic(runtime, env, txId);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestAlterKesus(runtime, ++txId, "/MyRoot", R"(Name: "Coord" Config { session_grace_period_millis: 2300 })");
        env.TestWaitNotification(runtime, txId);
        TestDropKesus(runtime, ++txId, "/MyRoot", "Coord");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(enqueue.size(), 1);
        const auto rows = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
        UNIT_ASSERT(rows.front().HasCoordinationNodeCreated());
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
        runtime.Send(new IEventHandle(schemeShard, blockedEnqueue.front()->GetRecipientRewrite(),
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
            const auto replica = DescribePath(runtime, "/MyRoot/replica", true);
            const auto& config = replica.GetPathDescription().GetTable().GetPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(config.ColumnFamiliesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(config.GetColumnFamilies(0).GetId(), 0);
            const auto& storage = config.GetColumnFamilies(0).GetStorageConfig();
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
        const auto after = DescribePath(runtime, "/MyRoot/orders", true);
        const auto& config = after.GetPathDescription().GetTable().GetPartitionConfig();
        UNIT_ASSERT_VALUES_EQUAL(config.ColumnFamiliesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(config.GetColumnFamilies(0).GetId(), 0);
        const auto& storage = config.GetColumnFamilies(0).GetStorageConfig();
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

    Y_UNIT_TEST(DirectPartitionResizeAndAssignmentRespectLocalState) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().InitYdbDriver(true).EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TestCreateReplication(runtime, ++txId, "/MyRoot", R"(
            Name: "Owner"
            Config { Specific { Targets { SrcPath: "/MyRoot1/Table" DstPath: "/MyRoot2/Table" } } }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto owner = DescribeSelf(runtime, "/MyRoot/Owner");
        TBlockEventEnqueue enqueue(runtime);
        TBlockEvents<NSchemeObjectEvents::TEvSchemeObjectEvents::TEvDelivered> delivered(runtime);
        CreateEventsTopic(runtime, env, txId);
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", R"(
            Name: "Volume"
            VolumeConfig {
                BlockSize: 4096 DiskId: "volume" StorageMediaKind: 1 TabletVersion: 3
                StoragePoolName: "source-ddisk-pool" FolderId: "testFolderId"
                Partitions { BlockCount: 32768 }
                ExplicitChannelProfiles { PoolKind: "pool-kind-1" }
                ExplicitChannelProfiles { PoolKind: "pool-kind-1" }
                VolumeExplicitChannelProfiles { PoolKind: "pool-kind-1" }
                VolumeExplicitChannelProfiles { PoolKind: "pool-kind-1" }
                VolumeExplicitChannelProfiles { PoolKind: "pool-kind-1" }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", R"(
            Name: "Volume"
            VolumeConfig { Version: 1 DiskId: "volume" Partitions { BlockCount: 65536 Type: Default } }
        )");
        env.TestWaitNotification(runtime, txId);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", R"(
            Name: "Volume"
            VolumeConfig { Version: 2 FolderId: "moved" }
        )");
        env.TestWaitNotification(runtime, txId);
        TestAssignBlockStoreVolume(runtime, ++txId, "/MyRoot", "Volume", "");
        TestAssignBlockStoreVolume(runtime, ++txId, "/MyRoot", "Volume", "", 1);
        TestAssignBlockStoreVolume(runtime, ++txId, "/MyRoot", "Volume", "", 2);
        TestAssignBlockStoreVolume(runtime, ++txId, "/MyRoot", "Volume", "", 3);
        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "Volume");
        env.TestWaitNotification(runtime, txId);
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 8);
        UNIT_ASSERT(events.front().GetBlockStoreVolumeCreated().HasConfig());
        UNIT_ASSERT(events[1].GetBlockStoreVolumeAltered().HasConfig());
        UNIT_ASSERT(events[2].GetBlockStoreVolumeAltered().HasConfig());
        for (const auto& event : events) {
            UNIT_ASSERT(!TStringBuf(event.SerializeAsString()).Contains("source-ddisk-pool"));
        }

        const TString target = "/MyRoot/Replica";
        const auto describe = [&]() {
            return DescribePath(runtime, target).GetPathDescription().GetBlockStoreVolumeDescription();
        };
        const auto apply = [&](const auto& event, NKikimrScheme::EStatus expected) {
            const auto* handler = NReplication::NController::FindSchemeObjectEventHandler(event.GetChangeCase());
            UNIT_ASSERT(handler);
            NKikimrSchemeOp::TPathDescription dst;
            if (!event.HasBlockStoreVolumeCreated()) {
                dst = DescribePath(runtime, target).GetPathDescription();
            }
            auto request = MakeHolder<TEvTx>(++txId, TTestTxConfig::SchemeShard);
            auto& tx = *request->Record.AddTransaction();
            tx = std::get<NKikimrSchemeOp::TModifyScheme>(handler->BuildOperation(event, target, dst));
            tx.SetInternal(true);
            if (event.HasBlockStoreVolumeCreated()) {
                tx.SetFailOnExist(true);
            } else {
                tx.AddApplyIf()->SetPathId(dst.GetSelf().GetPathId());
            }
            auto& receipt = *request->Record.MutableSchemeObjectEvent();
            TPathId(owner.GetSchemeshardId(), owner.GetPathId()).ToProto(receipt.MutableReplicationPathId());
            receipt.SetProducerId(event.GetProducerId());
            receipt.SetTargetId(1);
            receipt.SetSeqNo(event.GetSeqNo());
            receipt.SetFingerprint(event.GetSeqNo());
            AsyncSend(runtime, TTestTxConfig::SchemeShard, request.Release());
            TestModificationResult(runtime, txId, expected);
            if (expected == NKikimrScheme::StatusAccepted && !event.HasBlockStoreVolumeDropped()) {
                env.TestWaitNotification(runtime, txId);
            }
        };

        // when
        NKikimrSchemeOp::TBlockStoreVolumeDescription local;
        local.SetName("Replica");
        *local.MutableVolumeConfig() = events[0].GetBlockStoreVolumeCreated().GetConfig();
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", local.DebugString());
        env.TestWaitNotification(runtime, txId);
        const auto legacy = describe();
        apply(events[1], NKikimrScheme::StatusPreconditionFailed);
        apply(events[3], NKikimrScheme::StatusPreconditionFailed);
        apply(events[7], NKikimrScheme::StatusPreconditionFailed);

        // then
        UNIT_ASSERT_VALUES_EQUAL(describe().GetVolumeTabletId(), legacy.GetVolumeTabletId());
        UNIT_ASSERT_VALUES_EQUAL(describe().GetTokenVersion(), 0);
        UNIT_ASSERT_VALUES_EQUAL(describe().GetVolumeConfig().GetDiskId(), "volume");
        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "Replica");
        env.TestWaitNotification(runtime, txId);

#ifndef YDB_EMBEDDED_NBS_ENABLED
        apply(events[0], NKikimrScheme::StatusPreconditionFailed);
        TestDescribeResult(DescribePath(runtime, target), {NLs::PathNotExist});
#else
        // when
        local.SetName("Local");
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", local.DebugString());
        env.TestWaitNotification(runtime, txId);
        const auto localVolume = [&] {
            return DescribePath(runtime, "/MyRoot/Local").GetPathDescription().GetBlockStoreVolumeDescription();
        };
        const auto localTablet = localVolume().GetVolumeTabletId();
        auto invalid = events[0];
        auto& config = *invalid.MutableBlockStoreVolumeCreated()->MutableConfig();
        config.SetBlockSize(0);
        apply(invalid, NKikimrScheme::StatusPreconditionFailed);
        config.SetBlockSize(4096);
        config.SetStorageMediaKind(3);
        apply(invalid, NKikimrScheme::StatusPreconditionFailed);
        config.SetStorageMediaKind(1);
        config.MutablePartitions(0)->SetBlockCount(0);
        apply(invalid, NKikimrScheme::StatusPreconditionFailed);
        TestDescribeResult(DescribePath(runtime, target), {NLs::PathNotExist});

        apply(events[0], NKikimrScheme::StatusAccepted);
        const auto before = describe();
        const auto replicaId = before.GetVolumeConfig().GetDiskId();
        UNIT_ASSERT(replicaId.StartsWith("ydb-replica-"));
        UNIT_ASSERT_UNEQUAL(replicaId, localVolume().GetVolumeConfig().GetDiskId());
        apply(events[0], NKikimrScheme::StatusAccepted);
        UNIT_ASSERT_VALUES_EQUAL(describe().GetVolumeConfig().GetDiskId(), replicaId);

        local.SetName("Collision");
        local.MutableVolumeConfig()->SetDiskId(replicaId);
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", local.DebugString(), {NKikimrScheme::StatusPreconditionFailed});
        local.MutableVolumeConfig()->SetDiskId("./" + replicaId);
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", local.DebugString(), {NKikimrScheme::StatusPreconditionFailed});
        NKikimrSchemeOp::TBlockStoreVolumeDescription rename;
        rename.SetName("Local");
        rename.MutableVolumeConfig()->SetDiskId(replicaId);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", rename.DebugString(), {NKikimrScheme::StatusPreconditionFailed});
        rename.SetName("Replica");
        rename.MutableVolumeConfig()->SetDiskId("volume");
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", rename.DebugString(), {NKikimrScheme::StatusPreconditionFailed});

        apply(events[1], NKikimrScheme::StatusAccepted);
        apply(events[2], NKikimrScheme::StatusAccepted);
        apply(events[3], NKikimrScheme::StatusSuccess);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        apply(events[3], NKikimrScheme::StatusSuccess);

        // then
        const auto after = describe();
        UNIT_ASSERT_VALUES_EQUAL(after.GetVolumeConfig().GetDiskId(), replicaId);
        UNIT_ASSERT_VALUES_EQUAL(before.GetVolumeConfig().GetPartitions(0).GetBlockCount(), 32768);
        UNIT_ASSERT_VALUES_EQUAL(after.GetVolumeConfig().GetPartitions(0).GetBlockCount(), 65536);
        UNIT_ASSERT_VALUES_EQUAL(after.GetVolumeConfig().GetFolderId(), "moved");
        UNIT_ASSERT(!after.GetVolumeConfig().HasStoragePoolName());
        UNIT_ASSERT_VALUES_EQUAL(after.GetVolumeTabletId(), before.GetVolumeTabletId());
        UNIT_ASSERT_VALUES_EQUAL(after.GetPartitions(0).GetTabletId(), before.GetPartitions(0).GetTabletId());
        UNIT_ASSERT_VALUES_EQUAL(after.GetTokenVersion(), 1);

        // when
        TestAssignBlockStoreVolume(runtime, ++txId, "/MyRoot", "Replica", "", 1);
        apply(events[4], NKikimrScheme::StatusPreconditionFailed);
        TestAssignBlockStoreVolume(runtime, ++txId, "/MyRoot", "Replica", "local-assignment", 2);
        apply(events[6], NKikimrScheme::StatusPreconditionFailed);
        apply(events[7], NKikimrScheme::StatusPreconditionFailed);

        // then
        UNIT_ASSERT_VALUES_EQUAL(describe().GetTokenVersion(), 3);
        UNIT_ASSERT(!describe().GetMountToken().empty());

        // when
        TestAssignBlockStoreVolume(runtime, ++txId, "/MyRoot", "Replica", "", 3);
        using TNbsService = NYdb::NBS::NBlockStore::TEvService;
        TBlockEvents<TNbsService::TEvDeletePartitionRequest> cleanup(runtime);
        apply(events[7], NKikimrScheme::StatusAccepted);
        const auto reply = [&](ui32 error) {
            UNIT_ASSERT_VALUES_EQUAL(cleanup.front()->Cookie, txId);
            auto response = MakeHolder<TNbsService::TEvDeletePartitionResponse>();
            response->Record.MutableError()->SetCode(error);
            runtime.Send(new IEventHandle(cleanup.front()->Sender, cleanup.front()->GetRecipientRewrite(),
                response.Release(), 0, cleanup.front()->Cookie));
            cleanup.clear();
        };
        runtime.WaitFor("direct partition cleanup", [&] { return !cleanup.empty(); });
        reply(1);
        env.SimulateSleep(runtime, TDuration::Seconds(3));
        UNIT_ASSERT(!cleanup.empty());
        cleanup.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        // then
        runtime.WaitFor("retry unconfirmed cleanup after restart", [&] { return !cleanup.empty(); });
        reply(0);
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, target), {NLs::PathNotExist});
        UNIT_ASSERT_VALUES_EQUAL(localVolume().GetVolumeTabletId(), localTablet);
        UNIT_ASSERT_VALUES_EQUAL(localVolume().GetVolumeConfig().GetDiskId(), "volume");

        // when
        auto recreated = events.front();
        recreated.SetSeqNo(events.back().GetSeqNo() + 1);
        auto* path = recreated.MutableEntity()->MutablePath();
        path->MutablePathId()->SetLocalId(path->GetPathId().GetLocalId() + 1);
        path->SetCreateTxId(path->GetCreateTxId() + 1);
        apply(recreated, NKikimrScheme::StatusAccepted);

        // then
        const auto replacement = describe();
        UNIT_ASSERT_UNEQUAL(replacement.GetVolumeConfig().GetDiskId(), replicaId);
        UNIT_ASSERT_UNEQUAL(replacement.GetVolumeTabletId(), before.GetVolumeTabletId());
        apply(events[7], NKikimrScheme::StatusPreconditionFailed);
        UNIT_ASSERT_VALUES_EQUAL(describe().GetVolumeTabletId(), replacement.GetVolumeTabletId());
        UNIT_ASSERT(cleanup.empty());
#endif
    }

    Y_UNIT_TEST(BlockStoreDropPublishesOnlyAcceptedGenerationAfterReboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue enqueue(runtime);
        TBlockEvents<NSchemeObjectEvents::TEvSchemeObjectEvents::TEvDelivered> delivered(runtime);

        // given
        CreateEventsTopic(runtime, env, txId);
        NKikimrSchemeOp::TBlockStoreVolumeDescription volume;
        volume.SetName("Disk");
        auto& config = *volume.MutableVolumeConfig();
        config.SetBlockSize(4096);
        config.AddPartitions()->SetBlockCount(16);
        config.SetStoragePoolName("");
        config.SetChannelProfileId(0);
        config.SetFillGeneration(713);
        for (ui32 i = 0; i < 4; ++i) {
            config.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        }
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", volume.DebugString());
        env.TestWaitNotification(runtime, txId);
        const auto self = DescribeSelf(runtime, "/MyRoot/Disk");

        // when
        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "Disk", 712, {NKikimrScheme::StatusSuccess});
        env.TestWaitNotification(runtime, txId);
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> plan(runtime);
        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "Disk", 714);
        runtime.WaitFor("drop proposal", [&] { return !plan.empty(); });
        plan.Stop();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.TestWaitNotification(runtime, txId);

        // then
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2);
        const auto& created = events.front().GetBlockStoreVolumeCreated().GetConfig();
        UNIT_ASSERT_VALUES_EQUAL(created.GetFillGeneration(), 713);
        UNIT_ASSERT(!created.HasStoragePoolName());
        UNIT_ASSERT(!created.HasChannelProfileId());
        CheckPathEntity(events.back(), self, "/MyRoot/Disk");
        UNIT_ASSERT_VALUES_EQUAL(events.back().GetBlockStoreVolumeDropped().GetFillGeneration(), 714);
    }

    Y_UNIT_TEST(SolomonAdoptionPublishesBindingRequirementAfterReboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableSchemeObjectEvents(true));
        ui64 txId = 100;
        TBlockEventEnqueue enqueue(runtime);
        TBlockEvents<NSchemeObjectEvents::TEvSchemeObjectEvents::TEvDelivered> delivered(runtime);

        // given
        CreateEventsTopic(runtime, env, txId);
        TestCreateSolomon(runtime, ++txId, "/MyRoot", R"(Name: "Original" PartitionCount: 2)");
        env.TestWaitNotification(runtime, txId);
        const auto original = DescribePath(runtime, "/MyRoot/Original");
        const auto volume = TakeTabletsFromAnotherSolomonVol("Adopted", original.DebugString());

        // when
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> plan(runtime);
        TestCreateSolomon(runtime, ++txId, "/MyRoot", volume.DebugString());
        runtime.WaitFor("adoption proposal", [&] { return !plan.empty(); });
        plan.Stop();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.TestWaitNotification(runtime, txId);

        // then
        const auto events = ReadEventsOutbox(runtime);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2);
        const auto& created = events.front().GetSolomonVolumeCreated();
        UNIT_ASSERT(created.HasUsesAdoptedPartitions());
        UNIT_ASSERT(!created.GetUsesAdoptedPartitions());
        const auto& adopted = events.back().GetSolomonVolumeCreated();
        UNIT_ASSERT_VALUES_EQUAL(adopted.GetPartitionCount(), 2);
        UNIT_ASSERT(adopted.GetUsesAdoptedPartitions());
        UNIT_ASSERT(!adopted.HasStorageConfig());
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
