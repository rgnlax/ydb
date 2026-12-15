#pragma once

#include "schemeshard__scheme_object_events.h"

namespace NKikimr::NSchemeShard {

inline bool IsUserTablePath(const TPath& path) {
    const auto parent = path.Parent().Base();
    return parent->IsDirectory() || parent->IsDomainRoot();
}

inline bool SupportsColumnConstraints(const TPathElement& stream, bool pendingValidation = false) {
    const auto& attrs = stream.AsyncReplication;
    return attrs.IsMap() && (attrs["supports_column_constraint_barriers"].GetBoolean()
        || (pendingValidation && attrs["supports_column_constraints"].GetBoolean()));
}

inline bool DropsSequenceColumn(const TTableInfo::TColumn& column, ui64 version) {
    return column.DeleteVersion == version && !column.Name.StartsWith("__ydb_")
        && column.DefaultKind == ETableColumnDefaultKind::FromSequence && column.DefaultValue.StartsWith('/');
}

bool ResolveColumnConstraintTopic(TSchemeShard& ss, const TPath& path, NSchemeObjectEvents::TEventTopicIdentity& topic);
NKikimrSchemeObjectEvents::TColumnConstraintsChanged ColumnConstraintsChange(
    TOperationContext& context, const TTxState& txState, bool finishingBuild);
void PublishColumnConstraintsChange(TOperationContext& context, NIceDb::TNiceDb& db, const TTxState& txState,
    TStepId step, TTxId txId, bool finishingBuild);

void PublishIndexCreated(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, TStepId step, TTxId txId,
    const TString& replacedIndex = {});
void PublishIndexDropped(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, TStepId step, TTxId txId);
void PublishIndexRenamed(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& from, const TPath& to, TStepId step);

void PublishPrimaryKeyExtended(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path,
    const TTableInfo& table, TStepId step, TTxId txId, const NSchemeObjectEvents::TEventTopicIdentity& topic);
bool HasReplicationStream(TOperationContext& context, const TPath& path, bool requireSchemaChanges = false);
bool IsReplicatedSequenceDefault(TOperationContext& context, const TPath& sequence, TPathId exceptTable = {});
void PublishTableCreated(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, const TTableInfo& table,
    const NSchemeObjectEvents::TEventTopicIdentity& acceptedTopic = {});
void PublishTableAltered(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, const TTableInfo& table,
    const NKikimrSchemeOp::TTableDescription& previous, NKikimrSchemeObjectEvents::TTableAltered change);

}
