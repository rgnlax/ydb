#include "operation_rules.h"

#include <ydb/core/tx/replication/scheme_events/handlers/resource_pool.h>
#include <ydb/core/tx/replication/scheme_events/handlers/table.h>
#include <ydb/core/tx/schemeshard/generated/operation_registry.h>

#include <util/generic/algorithm.h>

#include <iterator>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

constexpr TOperationRule Publish(NKikimrSchemeOp::EOperationType type, TTxEventHandler handler) {
    return {static_cast<ui32>(type), EOperationRule::Publish, handler, nullptr};
}

constexpr TOperationRule ReportNotSupported(NKikimrSchemeOp::EOperationType type, const char* reason) {
    return {static_cast<ui32>(type), EOperationRule::ReportNotSupported, nullptr, reason};
}

constexpr TOperationRule Skip(NKikimrSchemeOp::EOperationType type, const char* reason) {
    return {static_cast<ui32>(type), EOperationRule::Skip, nullptr, reason};
}

constexpr TOperationRule OperationRules[] = {
    Publish(NKikimrSchemeOp::ESchemeOpCreateTable, &HandleCreateTable),
    Publish(NKikimrSchemeOp::ESchemeOpCreateIndexedTable, &HandleCreateTable),
    Publish(NKikimrSchemeOp::ESchemeOpDropTable, &HandleDropTable),
    Publish(NKikimrSchemeOp::ESchemeOpMoveTable, &HandleMoveTable),
    Publish(NKikimrSchemeOp::ESchemeOpApplyIndexBuild, &HandleApplyIndexBuild),
    Publish(NKikimrSchemeOp::ESchemeOpCreateResourcePool, &HandleCreateResourcePool),
    Publish(NKikimrSchemeOp::ESchemeOpAlterResourcePool, &HandleAlterResourcePool),
    Publish(NKikimrSchemeOp::ESchemeOpDropResourcePool, &HandleDropResourcePool),

    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterTable,
        "table_altered, column_constraints_changed, index_altered are not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpTruncateTable, "table_truncated is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables,
        "table_created is not published yet for copies"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpRestoreBackupCollection,
        "table_created is not published yet for restored tables"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropIndex, "index_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpMoveIndex, "index_renamed, index_dropped are not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateCdcStream, "changefeed_created is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterCdcStream, "changefeed_altered is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropCdcStream, "changefeed_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreatePersQueueGroup, "topic_created is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup, "topic_altered is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropPersQueueGroup, "topic_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpMkDir, "directory_created is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpRmDir, "directory_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpModifyACL, "grants_altered, owner_altered are not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterLogin, "events of users and groups are not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterUserAttributes, "user_attributes_altered is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpForceDropUnsafe, "a dropped subtree is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateSubDomain, "database_created is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateExtSubDomain, "database_created is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterSubDomain, "database_settings_changed is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterExtSubDomain, "database_settings_changed is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropSubDomain, "database_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpForceDropSubDomain, "database_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpForceDropExtSubDomain, "database_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateColumnStore, "column_store_created is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterColumnStore, "column_store_altered is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropColumnStore, "column_store_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateColumnTable, "column_table_created is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterColumnTable, "column_table_altered is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropColumnTable, "column_table_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateSequence, "sequence_created is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterSequence, "sequence_altered is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropSequence, "sequence_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateKesus, "coordination_node_created is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterKesus, "coordination_node_altered is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropKesus, "coordination_node_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateReplication, "async_replication_created is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterReplication, "async_replication_altered is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropReplication, "async_replication_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropReplicationCascade,
        "async_replication_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateTransfer, "transfer_created is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterTransfer, "transfer_altered is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropTransfer, "transfer_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropTransferCascade, "transfer_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateExternalTable,
        "external_table_created, external_table_altered are not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropExternalTable, "external_table_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateExternalDataSource,
        "external_data_source_created, external_data_source_altered are not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropExternalDataSource,
        "external_data_source_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateView, "view_created is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropView, "view_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateSecret, "secret_created, secret_altered are not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterSecret, "secret_altered is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropSecret, "secret_dropped is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpCreateStreamingQuery,
        "streaming_query_created, streaming_query_altered are not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpAlterStreamingQuery, "streaming_query_altered is not published yet"),
    ReportNotSupported(NKikimrSchemeOp::ESchemeOpDropStreamingQuery, "streaming_query_dropped is not published yet"),

    Skip(NKikimrSchemeOp::ESchemeOpCreateTableIndex, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpDropTableIndex, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpInitiateBuildIndexMainTable, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpFinalizeBuildIndexMainTable, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpAlterTableIndex, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpFinalizeBuildIndexImplTable, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpDropTableIndexAtMainTable, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpMoveTableIndex, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpMoveSequence, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateCdcStreamImpl, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateCdcStreamAtTable, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpAlterCdcStreamImpl, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpAlterCdcStreamAtTable, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpDropCdcStreamImpl, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpDropCdcStreamAtTable, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpRotateCdcStreamImpl, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpRotateCdcStreamAtTable, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpAlterExtSubDomainCreateHive, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpRestoreIncrementalBackupAtTable, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateLongIncrementalBackupOp, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateLongIncrementalRestoreOp, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateFullBackupOp, "a part of another operation"),
    Skip(NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions,
        "rows move between partitions, the schema stays the same"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateLock, "a lock of a long operation"),
    Skip(NKikimrSchemeOp::ESchemeOpDropLock, "a lock of a long operation"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateIndexBuild,
        "a step of an index build, the index is published when the build is applied"),
    Skip(NKikimrSchemeOp::ESchemeOpInitiateBuildIndexImplTable,
        "a step of an index build, the index is published when the build is applied"),
    Skip(NKikimrSchemeOp::ESchemeOpPrepareIndexValidation,
        "a step of an index build, the index is published when the build is applied"),
    Skip(NKikimrSchemeOp::ESchemeOpPrepareVectorIndex,
        "a step of an index build, the index is published when the build is applied"),
    Skip(NKikimrSchemeOp::ESchemeOpRepairIndexShadowData,
        "a step of an index build, the index is published when the build is applied"),
    Skip(NKikimrSchemeOp::ESchemeOpCancelIndexBuild, "the index has never been published"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateColumnBuild, "a step of adding a column with a default"),
    Skip(NKikimrSchemeOp::ESchemeOpDropColumnBuild, "a step of adding a column with a default"),
    Skip(NKikimrSchemeOp::ESchemeOpBackup, "rows are exported or imported, the schema stays the same"),
    Skip(NKikimrSchemeOp::ESchemeOpRestore, "rows are exported or imported, the schema stays the same"),
    Skip(NKikimrSchemeOp::ESchemeOpRestoreMultipleIncrementalBackups, "a step of a restore from an incremental backup"),
    Skip(NKikimrSchemeOp::ESchemeOpChangePathState, "a step of a restore from an incremental backup"),
    Skip(NKikimrSchemeOp::ESchemeOpIncrementalRestoreFinalize, "a step of a restore from an incremental backup"),
    Skip(NKikimrSchemeOp::ESchemeOpIncrementalRestoreLockTargets, "a step of a restore from an incremental backup"),
    Skip(NKikimrSchemeOp::ESchemeOpIncrementalRestoreUnlockTargets, "a step of a restore from an incremental backup"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateContinuousBackup, "backup objects belong to the source database only"),
    Skip(NKikimrSchemeOp::ESchemeOpAlterContinuousBackup, "backup objects belong to the source database only"),
    Skip(NKikimrSchemeOp::ESchemeOpDropContinuousBackup, "backup objects belong to the source database only"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateBackupCollection, "backup objects belong to the source database only"),
    Skip(NKikimrSchemeOp::ESchemeOpDropBackupCollection, "backup objects belong to the source database only"),
    Skip(NKikimrSchemeOp::ESchemeOpBackupBackupCollection, "backup objects belong to the source database only"),
    Skip(NKikimrSchemeOp::ESchemeOpBackupIncrementalBackupCollection,
        "backup objects belong to the source database only"),
    Skip(NKikimrSchemeOp::ESchemeOpRotateCdcStream, "backup objects belong to the source database only"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateSysView, "system views are created by every database itself"),
    Skip(NKikimrSchemeOp::ESchemeOpDropSysView, "system views are created by every database itself"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateRtmrVolume, "service objects are not replicated"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateBlockStoreVolume, "service objects are not replicated"),
    Skip(NKikimrSchemeOp::ESchemeOpAlterBlockStoreVolume, "service objects are not replicated"),
    Skip(NKikimrSchemeOp::ESchemeOpAssignBlockStoreVolume, "service objects are not replicated"),
    Skip(NKikimrSchemeOp::ESchemeOpDropBlockStoreVolume, "service objects are not replicated"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateSolomonVolume, "service objects are not replicated"),
    Skip(NKikimrSchemeOp::ESchemeOpAlterSolomonVolume, "service objects are not replicated"),
    Skip(NKikimrSchemeOp::ESchemeOpDropSolomonVolume, "service objects are not replicated"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateFileStore, "service objects are not replicated"),
    Skip(NKikimrSchemeOp::ESchemeOpAlterFileStore, "service objects are not replicated"),
    Skip(NKikimrSchemeOp::ESchemeOpDropFileStore, "service objects are not replicated"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateBlobDepot, "service objects are not replicated"),
    Skip(NKikimrSchemeOp::ESchemeOpCreateTestShardSet, "service objects are not replicated"),
    Skip(NKikimrSchemeOp::ESchemeOpDropTestShardSet, "service objects are not replicated"),
    Skip(NKikimrSchemeOp::ESchemeOpUpgradeSubDomain,
        "the database moves to its own SchemeShard, nothing changes for its users"),
    Skip(NKikimrSchemeOp::ESchemeOpUpgradeSubDomainDecision,
        "the database moves to its own SchemeShard, nothing changes for its users"),
    Skip(NKikimrSchemeOp::ESchemeOp_DEPRECATED_35, "SchemeShard does not execute this operation"),
    Skip(NKikimrSchemeOp::ESchemeOpAlterBlobDepot, "SchemeShard does not execute this operation"),
    Skip(NKikimrSchemeOp::ESchemeOpDropBlobDepot, "SchemeShard does not execute this operation"),
    Skip(NKikimrSchemeOp::ESchemeOpAlterExternalTable, "SchemeShard does not execute this operation"),
    Skip(NKikimrSchemeOp::ESchemeOpAlterExternalDataSource, "SchemeShard does not execute this operation"),
    Skip(NKikimrSchemeOp::ESchemeOpAlterView, "SchemeShard does not execute this operation"),
    Skip(NKikimrSchemeOp::ESchemeOpAlterBackupCollection, "SchemeShard does not execute this operation"),
};

constexpr size_t CountRules(NKikimrSchemeOp::EOperationType type) {
    size_t count = 0;
    for (const auto& rule : OperationRules) {
        count += rule.OperationType == static_cast<ui32>(type);
    }
    return count;
}

constexpr bool HasHandlerOrReason() {
    for (const auto& rule : OperationRules) {
        const bool hasReason = rule.Reason && *rule.Reason;
        const bool isPublished = rule.Rule == EOperationRule::Publish;
        if (isPublished != (rule.Handler != nullptr) || isPublished == hasReason) {
            return false;
        }
    }
    return true;
}

static_assert(std::size(OperationRules) == NSchemeShard::SchemeOperationCount,
    "Every scheme operation must have exactly one rule");
static_assert(NSchemeShard::CheckSchemeOperationRegistry<CountRules>());
static_assert(HasHandlerOrReason(),
    "A published operation needs a handler, any other operation needs a reason");

}

const TOperationRule* FindOperationRule(ui32 operationType) {
    const auto* rule = FindIf(std::begin(OperationRules), std::end(OperationRules), [&](const auto& candidate) {
        return candidate.OperationType == operationType;
    });
    return rule != std::end(OperationRules) ? rule : nullptr;
}

}
