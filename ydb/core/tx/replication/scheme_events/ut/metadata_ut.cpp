#include "mocks.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/yql_translation_settings.pb.h>
#include <ydb/public/api/protos/ydb_coordination.pb.h>

namespace NKikimr::NReplication::NSchemeEvents {

using namespace NTesting;

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

TEvent HandleSingleEvent(const TTxEvent& txEvent) {
    auto handled = HandleSuccessfully(txEvent);
    UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
    return handled.Events[0];
}

TTxEvent MakeObjectTxEvent(
    NKikimrSchemeOp::EOperationType operationType,
    NKikimrSchemeOp::EPathType pathType,
    NSchemeShard::ETxType txType)
{
    auto txEvent = MakeTxEvent(7, operationType);
    AddObject(txEvent, 57, "/Root/dir/object", pathType, txType);
    return txEvent;
}

NKikimrSchemeOp::TPathDescription& GetDescription(TTxEvent& txEvent) {
    return *txEvent.MutableObjects(0)->MutableDescription();
}

}

Y_UNIT_TEST_SUITE(TMetadataEventsTest) {
    Y_UNIT_TEST(ShouldPublishTextAndContextWhenViewIsCreated) {
        // given
        auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpCreateView, NKikimrSchemeOp::EPathTypeView, NSchemeShard::TxCreateView);
        auto& view = *GetDescription(txEvent).MutableViewDescription();
        view.SetQueryText("SELECT 1");
        view.MutableCapturedContext()->SetPathPrefix("/Root");
        view.MutableCapturedContext()->SetSyntaxVersion(1);
        view.MutableCapturedContext()->AddPragmas("AnsiInForEmptyOrNullableItemsCollections");

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        UNIT_ASSERT(event.GetEventType() == NKikimrReplicationSchemeEvents::VIEW_CREATED);
        UNIT_ASSERT_VALUES_EQUAL(event.GetViewCreated().GetName(), "object");
        const auto& definition = event.GetViewCreated().GetDefinition();
        UNIT_ASSERT_VALUES_EQUAL(definition.GetQueryText(), "SELECT 1");
        UNIT_ASSERT_VALUES_EQUAL(definition.GetPathPrefix(), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(definition.GetSyntaxVersion(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(definition.PragmasSize(), 1u);
        UNIT_ASSERT(!definition.HasPgParser());
    }

    Y_UNIT_TEST(ShouldPublishNameWhenViewIsDropped) {
        // given
        const auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpDropView, NKikimrSchemeOp::EPathTypeView, NSchemeShard::TxDropView);

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(event.GetViewDropped().GetName(), "object");
    }

    Y_UNIT_TEST(ShouldPublishOnlyNameWhenSecretIsCreatedAlteredAndDropped) {
        // given
        const auto created = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpCreateSecret, NKikimrSchemeOp::EPathTypeSecret, NSchemeShard::TxCreateSecret);
        const auto altered = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpAlterSecret, NKikimrSchemeOp::EPathTypeSecret, NSchemeShard::TxAlterSecret);
        const auto dropped = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpDropSecret, NKikimrSchemeOp::EPathTypeSecret, NSchemeShard::TxDropSecret);

        // when
        const auto createdEvent = HandleSingleEvent(created);
        const auto alteredEvent = HandleSingleEvent(altered);
        const auto droppedEvent = HandleSingleEvent(dropped);

        // then
        UNIT_ASSERT_VALUES_EQUAL(createdEvent.GetSecretCreated().GetName(), "object");
        UNIT_ASSERT_VALUES_EQUAL(alteredEvent.GetSecretAltered().GetName(), "object");
        UNIT_ASSERT_VALUES_EQUAL(droppedEvent.GetSecretDropped().GetName(), "object");
    }

    Y_UNIT_TEST(ShouldPublishAlteredWhenSecretIsReplaced) {
        // given
        const auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpCreateSecret, NKikimrSchemeOp::EPathTypeSecret, NSchemeShard::TxAlterSecret);

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        UNIT_ASSERT(event.GetEventType() == NKikimrReplicationSchemeEvents::SECRET_ALTERED);
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenSecretIsReplica) {
        // given
        auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpCreateSecret, NKikimrSchemeOp::EPathTypeSecret, NSchemeShard::TxCreateSecret);
        GetDescription(txEvent).MutableSecretDescription()->SetMode(NKikimrSchemeOp::TSecretDescription::READ_ONLY);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
    }

    Y_UNIT_TEST(ShouldPublishLocationWhenExternalDataSourceIsCreatedAndReplaced) {
        // given
        auto created = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpCreateExternalDataSource,
            NKikimrSchemeOp::EPathTypeExternalDataSource,
            NSchemeShard::TxCreateExternalDataSource);
        GetDescription(created).MutableExternalDataSourceDescription()->SetLocation("localhost:1");
        auto replaced = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpCreateExternalDataSource,
            NKikimrSchemeOp::EPathTypeExternalDataSource,
            NSchemeShard::TxAlterExternalDataSource);
        replaced.MutableModifyScheme()->MutableCreateExternalDataSource()->SetLocation("localhost:2");

        // when
        const auto createdEvent = HandleSingleEvent(created);
        const auto replacedEvent = HandleSingleEvent(replaced);

        // then
        UNIT_ASSERT_VALUES_EQUAL(
            createdEvent.GetExternalDataSourceCreated().GetDefinition().GetLocation(), "localhost:1");
        UNIT_ASSERT_VALUES_EQUAL(
            replacedEvent.GetExternalDataSourceAltered().GetChanges().GetLocation(), "localhost:2");
    }

    Y_UNIT_TEST(ShouldPublishNameWhenExternalDataSourceIsDropped) {
        // given
        const auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpDropExternalDataSource,
            NKikimrSchemeOp::EPathTypeExternalDataSource,
            NSchemeShard::TxDropExternalDataSource);

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(event.GetExternalDataSourceDropped().GetName(), "object");
    }

    Y_UNIT_TEST(ShouldPublishColumnsAndDataSourceWhenExternalTableIsCreatedAndReplaced) {
        // given
        auto created = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpCreateExternalTable,
            NKikimrSchemeOp::EPathTypeExternalTable,
            NSchemeShard::TxCreateExternalTable);
        created.MutableObjects(0)->MutableSourcePathId()->SetOwnerId(SchemeShardId);
        created.MutableObjects(0)->MutableSourcePathId()->SetLocalId(60);
        created.MutableObjects(0)->SetSourcePath("/Root/source");
        auto& table = *GetDescription(created).MutableExternalTableDescription();
        table.SetLocation("/folder/");
        auto& column = *table.AddColumns();
        column.SetId(1);
        column.SetName("key");
        column.SetType("Uint64");
        column.SetNotNull(true);
        auto replaced = created;
        replaced.MutableObjects(0)->SetTxType(static_cast<ui32>(NSchemeShard::TxAlterExternalTable));

        // when
        const auto createdEvent = HandleSingleEvent(created);
        const auto replacedEvent = HandleSingleEvent(replaced);

        // then
        const auto& definition = createdEvent.GetExternalTableCreated();
        UNIT_ASSERT_VALUES_EQUAL(definition.GetDataSource().GetId(), "41:60");
        UNIT_ASSERT_VALUES_EQUAL(definition.GetDataSource().GetPath(), "/Root/source");
        UNIT_ASSERT_VALUES_EQUAL(definition.GetDefinition().GetLocation(), "/folder/");
        UNIT_ASSERT_VALUES_EQUAL(definition.GetDefinition().ColumnsSize(), 1u);
        UNIT_ASSERT(definition.GetDefinition().GetColumns(0).GetNotNull());
        UNIT_ASSERT_VALUES_EQUAL(replacedEvent.GetExternalTableAltered().GetChanges().ColumnsSize(), 1u);
    }

    Y_UNIT_TEST(ShouldPublishDataSourceWhenExternalTableIsDropped) {
        // given
        auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpDropExternalTable,
            NKikimrSchemeOp::EPathTypeExternalTable,
            NSchemeShard::TxDropExternalTable);
        txEvent.MutableObjects(0)->SetSourcePath("/Root/source");

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(event.GetExternalTableDropped().GetName(), "object");
        UNIT_ASSERT_VALUES_EQUAL(event.GetExternalTableDropped().GetDataSource().GetPath(), "/Root/source");
    }

    Y_UNIT_TEST(ShouldPublishTextWhenStreamingQueryIsCreatedAndAltered) {
        // given
        auto created = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpCreateStreamingQuery,
            NKikimrSchemeOp::EPathTypeStreamingQuery,
            NSchemeShard::TxCreateStreamingQuery);
        (*GetDescription(created).MutableStreamingQueryDescription()
            ->MutableProperties()->MutableProperties())["__query_text"] = "SELECT 1";
        auto altered = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpAlterStreamingQuery,
            NKikimrSchemeOp::EPathTypeStreamingQuery,
            NSchemeShard::TxAlterStreamingQuery);
        (*altered.MutableModifyScheme()->MutableCreateStreamingQuery()
            ->MutableProperties()->MutableProperties())["__query_text"] = "SELECT 2";

        // when
        const auto createdEvent = HandleSingleEvent(created);
        const auto alteredEvent = HandleSingleEvent(altered);

        // then
        UNIT_ASSERT_VALUES_EQUAL(
            createdEvent.GetStreamingQueryCreated().GetDefinition().GetQueryText(), "SELECT 1");
        UNIT_ASSERT_VALUES_EQUAL(alteredEvent.GetStreamingQueryAltered().GetChanges().GetQueryText(), "SELECT 2");
    }

    Y_UNIT_TEST(ShouldPublishOnlyDropWhenStreamingQueryIsDroppedInTwoRequests) {
        // given
        auto started = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpAlterStreamingQuery,
            NKikimrSchemeOp::EPathTypeStreamingQuery,
            NSchemeShard::TxAlterStreamingQuery);
        (*started.MutableModifyScheme()->MutableCreateStreamingQuery()
            ->MutableProperties()->MutableProperties())["__inflight_operation"] = "drop";
        const auto finished = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpDropStreamingQuery,
            NKikimrSchemeOp::EPathTypeStreamingQuery,
            NSchemeShard::TxDropStreamingQuery);

        // when
        const auto startedHandled = HandleSuccessfully(started);
        const auto finishedEvent = HandleSingleEvent(finished);

        // then
        UNIT_ASSERT(startedHandled.Events.empty());
        UNIT_ASSERT_VALUES_EQUAL(finishedEvent.GetStreamingQueryDropped().GetName(), "object");
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenStreamingQueryOperationIsCompleted) {
        // given
        auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpAlterStreamingQuery,
            NKikimrSchemeOp::EPathTypeStreamingQuery,
            NSchemeShard::TxAlterStreamingQuery);
        txEvent.MutableModifyScheme()->SetReplaceIfExists(true);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT(handled.NotSupportedChanges.empty());
    }

    Y_UNIT_TEST(ShouldPublishTargetWhenReplicationIsCreated) {
        // given
        auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpCreateReplication,
            NKikimrSchemeOp::EPathTypeReplication,
            NSchemeShard::TxCreateReplication);
        auto& config = *GetDescription(txEvent).MutableReplicationDescription()->MutableConfig();
        config.MutableSrcConnectionParams()->SetEndpoint("localhost:2135");
        config.MutableSrcConnectionParams()->SetDatabase("/Source");
        auto& target = *config.MutableSpecific()->AddTargets();
        target.SetSrcPath("/Source/table");
        target.SetDstPath("/Root/replica");

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        const auto& definition = event.GetAsyncReplicationCreated().GetDefinition();
        UNIT_ASSERT_VALUES_EQUAL(definition.GetEndpoint(), "localhost:2135");
        UNIT_ASSERT_VALUES_EQUAL(definition.GetDatabase(), "/Source");
        UNIT_ASSERT_VALUES_EQUAL(definition.GetSource(), "/Source/table");
        UNIT_ASSERT_VALUES_EQUAL(definition.GetDestination(), "/Root/replica");
    }

    Y_UNIT_TEST(ShouldPublishPauseWhenReplicationIsCreatedPaused) {
        // given
        auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpCreateReplication,
            NKikimrSchemeOp::EPathTypeReplication,
            NSchemeShard::TxCreateReplication);
        auto& replication = *GetDescription(txEvent).MutableReplicationDescription();
        replication.MutableConfig()->MutableSpecific()->AddTargets()->SetSrcPath("/Source/table");
        replication.MutableState()->MutablePaused();

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 2u);
        UNIT_ASSERT(handled.Events[0].HasAsyncReplicationCreated());
        UNIT_ASSERT(handled.Events[1].GetAsyncReplicationAltered().GetChanges().GetPaused());
    }

    Y_UNIT_TEST(ShouldReportTargetsWhenReplicationHasSeveral) {
        // given
        auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpCreateReplication,
            NKikimrSchemeOp::EPathTypeReplication,
            NSchemeShard::TxCreateReplication);
        auto& specific = *GetDescription(txEvent).MutableReplicationDescription()->MutableConfig()->MutableSpecific();
        specific.AddTargets()->SetSrcPath("/Source/first");
        specific.AddTargets()->SetSrcPath("/Source/second");

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
        UNIT_ASSERT(!handled.Events[0].GetAsyncReplicationCreated().GetDefinition().HasSource());
        UNIT_ASSERT_VALUES_EQUAL(handled.NotSupportedChanges.size(), 2u);
    }

    Y_UNIT_TEST(ShouldPublishPausedOnlyWhenRunStateOfReplicationIsChanged) {
        // given
        const auto alter = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpAlterReplication,
            NKikimrSchemeOp::EPathTypeReplication,
            NSchemeShard::TxAlterReplication);
        auto paused = alter;
        paused.MutableModifyScheme()->MutableAlterReplication()->MutableState()->MutablePaused();
        auto resumed = alter;
        resumed.MutableModifyScheme()->MutableAlterReplication()->MutableState()->MutableStandBy();
        auto done = alter;
        done.MutableModifyScheme()->MutableAlterReplication()->MutableState()->MutableDone();

        // when
        const auto pausedEvent = HandleSingleEvent(paused);
        const auto resumedEvent = HandleSingleEvent(resumed);
        const auto doneHandled = HandleSuccessfully(done);

        // then
        UNIT_ASSERT(pausedEvent.GetAsyncReplicationAltered().GetChanges().GetPaused());
        UNIT_ASSERT(resumedEvent.GetAsyncReplicationAltered().GetChanges().HasPaused());
        UNIT_ASSERT(!resumedEvent.GetAsyncReplicationAltered().GetChanges().GetPaused());
        UNIT_ASSERT(doneHandled.Events.empty());
        UNIT_ASSERT_VALUES_EQUAL(doneHandled.NotSupportedChanges.size(), 1u);
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenControllerReportsSchemaSync) {
        // given
        auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpAlterReplication,
            NKikimrSchemeOp::EPathTypeReplication,
            NSchemeShard::TxAlterReplication);
        txEvent.MutableModifyScheme()->SetInternal(true);
        txEvent.MutableModifyScheme()->MutableAlterReplication()->MutableConfig()->MutableSchemaSync();

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT(handled.NotSupportedChanges.empty());
    }

    Y_UNIT_TEST(ShouldPublishNameWhenReplicationAndTransferAreDropped) {
        // given
        const auto replication = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpDropReplicationCascade,
            NKikimrSchemeOp::EPathTypeReplication,
            NSchemeShard::TxDropReplicationCascade);
        const auto transfer = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpDropTransfer,
            NKikimrSchemeOp::EPathTypeTransfer,
            NSchemeShard::TxDropReplication);

        // when
        const auto replicationEvent = HandleSingleEvent(replication);
        const auto transferEvent = HandleSingleEvent(transfer);

        // then
        UNIT_ASSERT_VALUES_EQUAL(replicationEvent.GetAsyncReplicationDropped().GetName(), "object");
        UNIT_ASSERT_VALUES_EQUAL(transferEvent.GetTransferDropped().GetName(), "object");
    }

    Y_UNIT_TEST(ShouldPublishLambdaAndBatchingWhenTransferIsCreated) {
        // given
        auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpCreateTransfer,
            NKikimrSchemeOp::EPathTypeTransfer,
            NSchemeShard::TxCreateReplication);
        auto& specific = *GetDescription(txEvent).MutableReplicationDescription()
            ->MutableConfig()->MutableTransferSpecific();
        specific.MutableTarget()->SetSrcPath("/Root/topic");
        specific.MutableTarget()->SetDstPath("/Root/table");
        specific.MutableTarget()->SetTransformLambda("($x) -> ($x)");
        specific.MutableBatching()->SetBatchSizeBytes(1024);
        specific.MutableBatching()->SetFlushIntervalMilliSeconds(500);

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        const auto& definition = event.GetTransferCreated().GetDefinition();
        UNIT_ASSERT_VALUES_EQUAL(definition.GetSource(), "/Root/topic");
        UNIT_ASSERT_VALUES_EQUAL(definition.GetDestination(), "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(definition.GetTransformLambda(), "($x) -> ($x)");
        UNIT_ASSERT_VALUES_EQUAL(definition.GetBatchSizeBytes(), 1024u);
        UNIT_ASSERT_VALUES_EQUAL(definition.GetFlushIntervalMs(), 500u);
    }

    Y_UNIT_TEST(ShouldPublishPausedAndReportLambdaWhenTransferIsAltered) {
        // given
        auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpAlterTransfer,
            NKikimrSchemeOp::EPathTypeTransfer,
            NSchemeShard::TxAlterReplication);
        auto& changes = *txEvent.MutableModifyScheme()->MutableAlterReplication();
        changes.MutableState()->MutablePaused();
        changes.MutableAlterTransfer()->SetTransformLambda("($x) -> ($x)");

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
        UNIT_ASSERT(handled.Events[0].GetTransferAltered().GetChanges().GetPaused());
        UNIT_ASSERT_VALUES_EQUAL(handled.NotSupportedChanges.size(), 1u);
    }

    Y_UNIT_TEST(ShouldPublishDescribedSettingsWhenSequenceIsCreated) {
        // given
        auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpCreateSequence,
            NKikimrSchemeOp::EPathTypeSequence,
            NSchemeShard::TxCreateSequence);
        auto& sequence = *GetDescription(txEvent).MutableSequenceDescription();
        sequence.SetStartValue(5);
        sequence.SetIncrement(2);
        sequence.SetDataType("Int64");

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        const auto& definition = event.GetSequenceCreated().GetDefinition();
        UNIT_ASSERT_VALUES_EQUAL(definition.GetStartValue(), 5);
        UNIT_ASSERT_VALUES_EQUAL(definition.GetIncrement(), 2);
        UNIT_ASSERT_VALUES_EQUAL(definition.GetDataType(), "Int64");
        UNIT_ASSERT(!definition.HasNextValue());
    }

    Y_UNIT_TEST(ShouldPublishRequestedSettingsAndNextValueWhenSequenceIsRestarted) {
        // given
        auto withValue = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpAlterSequence,
            NKikimrSchemeOp::EPathTypeSequence,
            NSchemeShard::TxAlterSequence);
        GetDescription(withValue).MutableSequenceDescription()->SetStartValue(5);
        withValue.MutableModifyScheme()->MutableSequence()->SetRestart(true);
        auto withoutValue = withValue;
        withValue.MutableModifyScheme()->MutableSequence()->SetIncrement(3);
        withValue.MutableModifyScheme()->MutableSequence()->MutableSetVal()->SetNextValue(100);

        // when
        const auto withValueEvent = HandleSingleEvent(withValue);
        const auto withoutValueEvent = HandleSingleEvent(withoutValue);

        // then
        const auto& changes = withValueEvent.GetSequenceAltered().GetChanges();
        UNIT_ASSERT_VALUES_EQUAL(changes.GetIncrement(), 3);
        UNIT_ASSERT_VALUES_EQUAL(changes.GetNextValue(), 100);
        UNIT_ASSERT(!changes.HasStartValue());
        UNIT_ASSERT_VALUES_EQUAL(withoutValueEvent.GetSequenceAltered().GetChanges().GetNextValue(), 5);
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenSequenceBelongsToIndexBuild) {
        // given
        auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpAlterSequence,
            NKikimrSchemeOp::EPathTypeSequence,
            NSchemeShard::TxAlterSequence);
        txEvent.MutableModifyScheme()->SetInternal(true);
        txEvent.MutableObjects(0)->SetParentPathType(NKikimrSchemeOp::EPathTypeTable);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT(handled.NotSupportedChanges.empty());
    }

    Y_UNIT_TEST(ShouldPublishNameWhenSequenceIsDropped) {
        // given
        const auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpDropSequence, NKikimrSchemeOp::EPathTypeSequence, NSchemeShard::TxDropSequence);

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(event.GetSequenceDropped().GetName(), "object");
    }

    Y_UNIT_TEST(ShouldPublishConfigWhenCoordinationNodeIsCreatedAndAltered) {
        // given
        auto created = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpCreateKesus, NKikimrSchemeOp::EPathTypeKesus, NSchemeShard::TxCreateKesus);
        GetDescription(created).MutableKesus()->MutableConfig()->set_self_check_period_millis(1000);
        auto altered = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpAlterKesus, NKikimrSchemeOp::EPathTypeKesus, NSchemeShard::TxAlterKesus);
        altered.MutableModifyScheme()->MutableKesus()->MutableConfig()->set_session_grace_period_millis(2000);

        // when
        const auto createdEvent = HandleSingleEvent(created);
        const auto alteredEvent = HandleSingleEvent(altered);

        // then
        UNIT_ASSERT_VALUES_EQUAL(
            createdEvent.GetCoordinationNodeCreated().GetDefinition().self_check_period_millis(), 1000u);
        UNIT_ASSERT_VALUES_EQUAL(
            alteredEvent.GetCoordinationNodeAltered().GetChanges().session_grace_period_millis(), 2000u);
    }

    Y_UNIT_TEST(ShouldPublishNameWhenCoordinationNodeIsDropped) {
        // given
        const auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpDropKesus, NKikimrSchemeOp::EPathTypeKesus, NSchemeShard::TxDropKesus);

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(event.GetCoordinationNodeDropped().GetName(), "object");
    }

    Y_UNIT_TEST(ShouldPublishEveryDirectoryWhenNestedOnesAreCreated) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpMkDir);
        AddObject(txEvent, 57, "/Root/archive", NKikimrSchemeOp::EPathTypeDir, NSchemeShard::TxMkDir);
        AddObject(txEvent, 58, "/Root/archive/2026", NKikimrSchemeOp::EPathTypeDir, NSchemeShard::TxMkDir);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[0].GetDirectoryCreated().GetName(), "archive");
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[1].GetDirectoryCreated().GetName(), "2026");
    }

    Y_UNIT_TEST(ShouldPublishNameWhenDirectoryIsDropped) {
        // given
        const auto txEvent = MakeObjectTxEvent(
            NKikimrSchemeOp::ESchemeOpRmDir, NKikimrSchemeOp::EPathTypeDir, NSchemeShard::TxRmDir);

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(event.GetDirectoryDropped().GetName(), "object");
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenServiceDirectoriesAreCreated) {
        // given
        auto sessions = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpMkDir);
        AddObject(sessions, 57, "/Root/.tmp", NKikimrSchemeOp::EPathTypeDir, NSchemeShard::TxMkDir);
        AddObject(sessions, 58, "/Root/.tmp/sessions", NKikimrSchemeOp::EPathTypeDir, NSchemeShard::TxMkDir);
        AddObject(sessions, 59, "/Root/.tmp/sessions/id", NKikimrSchemeOp::EPathTypeDir, NSchemeShard::TxMkDir);
        auto exported = MakeTxEvent(8, NKikimrSchemeOp::ESchemeOpMkDir);
        exported.MutableModifyScheme()->SetInternal(true);
        AddObject(exported, 60, "/Root/export-1", NKikimrSchemeOp::EPathTypeDir, NSchemeShard::TxMkDir);

        // when
        const auto sessionsHandled = HandleSuccessfully(sessions);
        const auto exportedHandled = HandleSuccessfully(exported);

        // then
        UNIT_ASSERT(sessionsHandled.Events.empty());
        UNIT_ASSERT(exportedHandled.Events.empty());
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenAllObjectsAreTemporary) {
        // given
        auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpDropView);
        AddObject(
            txEvent, 57, "/Root/.tmp/sessions/id/view", NKikimrSchemeOp::EPathTypeView, NSchemeShard::TxDropView);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT(handled.NotSupportedChanges.empty());
    }

    Y_UNIT_TEST(ShouldFailWhenObjectOfOperationIsAbsent) {
        // given
        const auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpCreateView);

        // when
        const auto result = HandleTxEvent(txEvent);

        // then
        UNIT_ASSERT(std::holds_alternative<TError>(result));
    }
}

}
