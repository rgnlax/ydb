#include "column_constraints.h"

#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/index_builder.pb.h>
#include <ydb/core/scheme/protos/pathid.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>
#include <ydb/public/api/protos/ydb_value.pb.h>

#include <util/generic/algorithm.h>
#include <util/generic/is_in.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TColumnConstraintChanges;
using NKikimrReplicationSchemeEvents::TEntityRef;
using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrSchemeOp::TColumnDescription;
using NKikimrSchemeOp::TTableDescription;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

TStringBuf GetLastName(TStringBuf path) {
    return path.RAfter('/');
}

TEntityRef MakeSequenceRef(const TString& path, const TTableDescription& table) {
    TEntityRef reference;
    reference.SetType(NKikimrReplicationSchemeEvents::ENTITY_TYPE_SEQUENCE);
    reference.SetPath(path);
    const auto* sequence = FindIfPtr(table.GetSequences(), [&](const auto& description) {
        return GetLastName(description.GetName()) == GetLastName(path);
    });
    if (sequence) {
        reference.SetId(MakeEntityId(sequence->GetPathId()));
    }
    return reference;
}

const TColumnDescription* FindColumn(const TTableDescription& table, const TString& name) {
    return FindIfPtr(table.GetColumns(), [&](const auto& column) {
        return column.GetName() == name;
    });
}

}

bool HasDefaultChange(const TColumnDescription& column) {
    return column.GetDefaultValueCase() != TColumnDescription::DEFAULTVALUE_NOT_SET;
}

bool IsDefaultCarried(const TColumnDescription& column) {
    return column.GetDefaultValueCase() != TColumnDescription::kDefaultFromExpression;
}

TColumnConstraint MakeConstraint(
    const TColumnDescription& requested,
    const TColumnDescription& described,
    const TTableDescription& table)
{
    TColumnConstraint constraint;
    constraint.SetName(requested.GetName());
    constraint.SetType(described.GetType());
    if (requested.HasNotNull()) {
        constraint.SetNotNull(requested.GetNotNull());
    }
    switch (requested.GetDefaultValueCase()) {
        case TColumnDescription::kDefaultFromLiteral:
            *constraint.MutableDefaultFromLiteral() = requested.GetDefaultFromLiteral();
            break;
        case TColumnDescription::kDefaultFromSequence:
            *constraint.MutableDefaultFromSequence() = MakeSequenceRef(requested.GetDefaultFromSequence(), table);
            break;
        case TColumnDescription::kEmptyDefault:
            constraint.SetDropDefault(true);
            break;
        case TColumnDescription::kDefaultFromExpression:
        case TColumnDescription::DEFAULTVALUE_NOT_SET:
            break;
    }
    return constraint;
}

TEvent MakeConstraintsChanged(const TTxEventObject& table, TColumnConstraintChanges changes) {
    auto event = MakeEvent(
        table,
        NKikimrReplicationSchemeEvents::COLUMN_CONSTRAINTS_CHANGED,
        NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);
    auto& changed = *event.MutableColumnConstraintsChanged();
    changed.SetName(GetObjectName(table));
    changed.MutableChanges()->Swap(&changes);
    return event;
}

std::optional<TEvent> MakeLiteralDefaults(const TTxEventObject& object) {
    const auto& table = object.GetDescription().GetTable();
    TColumnConstraintChanges changes;
    for (const auto& column : table.GetColumns()) {
        if (column.GetDefaultValueCase() == TColumnDescription::kDefaultFromLiteral && !column.GetIsBuildInProgress()) {
            *changes.AddColumns() = MakeConstraint(column, column, table);
        }
    }
    if (changes.ColumnsSize() == 0) {
        return std::nullopt;
    }
    return MakeConstraintsChanged(object, std::move(changes));
}

THandleResult HandleApplyColumnBuild(const TTxEvent& txEvent) {
    const auto* object = FindMainTable(txEvent);
    if (!object) {
        return THandledTxEvent{};
    }
    if (!object->GetDescription().HasTable()) {
        return MakeNoDescriptionError(txEvent, *object);
    }

    THandledTxEvent handled;
    TColumnConstraintChanges changes;
    const auto& table = object->GetDescription().GetTable();
    for (const auto& built : txEvent.GetModifyScheme().GetInitiateColumnBuild().column()) {
        const auto* described = FindColumn(table, built.GetColumnName());
        if (!described) {
            return MakeNoDescriptionError(txEvent, *object);
        }
        if (built.GetColumnName() == NTableIndex::NFulltext::RowIdColumn) {
            handled.NotSupportedChanges.push_back("the row id column of a fulltext index is not published");
            continue;
        }
        if (built.has_default_from_expression()) {
            handled.NotSupportedChanges.push_back("generated columns are not published yet");
            continue;
        }
        auto& constraint = *changes.AddColumns();
        constraint.SetName(built.GetColumnName());
        constraint.SetType(described->GetType());
        constraint.SetNotNull(built.GetNotNull());
        if (built.has_default_from_sequence()) {
            *constraint.MutableDefaultFromSequence() = MakeSequenceRef(built.default_from_sequence(), table);
        } else if (built.has_default_from_literal()) {
            *constraint.MutableDefaultFromLiteral() = built.default_from_literal();
        }
        if (!IsIn({"", "default"}, built.GetFamily())) {
            handled.NotSupportedChanges.push_back("the family of a new column with a default is not published yet");
        }
    }
    if (changes.ColumnsSize() > 0) {
        changes.SetBackfill(true);
        handled.Events.push_back(MakeConstraintsChanged(*object, std::move(changes)));
    } else if (handled.NotSupportedChanges.empty()) {
        handled.NotSupportedChanges.push_back("the record of a new column with a default does not name the column");
    }
    return handled;
}

}
