#include "ddl_intent.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/schemeshard/schemeshard_audit_log_fragment.h>
#include <ydb/core/tx/schemeshard/tx_event_log/sensitive_fields.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <util/string/builder.h>

#include <optional>

namespace NKikimr::NDdlGateway {

namespace {

using NKikimrDdlGateway::TDdlIntent;
using NKikimrDdlGateway::TDdlTarget;
using NKikimrDdlGateway::TEvForwardDdl;
using NKikimrSchemeOp::TModifyScheme;

bool IsInternalOperation(const TModifyScheme& modifyScheme) {
    switch (modifyScheme.GetOperationType()) {
        case NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions:
        case NKikimrSchemeOp::ESchemeOpCreateLock:
        case NKikimrSchemeOp::ESchemeOpDropLock:
            return true;
        default:
            return false;
    }
}

bool CreatesUnnamedObjects(const TModifyScheme& modifyScheme) {
    return modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpRestoreBackupCollection;
}

bool HasRelativeAuditPath(NKikimrSchemeOp::EOperationType operationType) {
    switch (operationType) {
        case NKikimrSchemeOp::ESchemeOpCreateResourcePool:
        case NKikimrSchemeOp::ESchemeOpAlterResourcePool:
        case NKikimrSchemeOp::ESchemeOpDropResourcePool:
        case NKikimrSchemeOp::ESchemeOpCreateStreamingQuery:
        case NKikimrSchemeOp::ESchemeOpAlterStreamingQuery:
        case NKikimrSchemeOp::ESchemeOpDropStreamingQuery:
        case NKikimrSchemeOp::ESchemeOpTruncateTable:
            return true;
        default:
            return false;
    }
}

bool IsIndexTableAlter(const TModifyScheme& modifyScheme) {
    return modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable
        && NTableIndex::IsImplTable(modifyScheme.GetAlterTable().GetName());
}

TDdlTarget MakePathTarget(const TString& path) {
    TDdlTarget target;
    target.SetPath(CanonizePath(path));
    return target;
}

TDdlTarget MakePathIdTarget(const TPathId& pathId) {
    TDdlTarget target;
    pathId.ToProto(target.MutablePathId());
    return target;
}

std::optional<TPathId> FindRequestedPathId(ui64 schemeShardId, const TModifyScheme& modifyScheme) {
    if (modifyScheme.HasDrop() && modifyScheme.GetDrop().GetName().empty() && modifyScheme.GetDrop().HasId()) {
        return TPathId(schemeShardId, modifyScheme.GetDrop().GetId());
    }
    if (modifyScheme.GetAlterTable().GetName().empty() && modifyScheme.GetAlterTable().HasPathId()) {
        return TPathId::FromProto(modifyScheme.GetAlterTable().GetPathId());
    }
    if (modifyScheme.GetAlterReplication().GetName().empty() && modifyScheme.GetAlterReplication().HasPathId()) {
        return TPathId::FromProto(modifyScheme.GetAlterReplication().GetPathId());
    }
    return std::nullopt;
}

TVector<TString> FindPaths(const TModifyScheme& modifyScheme) {
    const auto& workingDir = modifyScheme.GetWorkingDir();
    switch (modifyScheme.GetOperationType()) {
        case NKikimrSchemeOp::ESchemeOpAlterTable:
            if (IsIndexTableAlter(modifyScheme)) {
                return {workingDir, JoinPath({workingDir, modifyScheme.GetAlterTable().GetName()})};
            }
            break;
        case NKikimrSchemeOp::ESchemeOpCreateColumnTable:
            return {JoinPath({workingDir, modifyScheme.GetCreateColumnTable().GetName()})};
        case NKikimrSchemeOp::ESchemeOpApplyIndexBuild:
            return {modifyScheme.GetApplyIndexBuild().GetTablePath()};
        case NKikimrSchemeOp::ESchemeOpDropIndex:
            return {JoinPath({workingDir, modifyScheme.GetDropIndex().GetTableName()})};
        case NKikimrSchemeOp::ESchemeOpMoveIndex:
            return {modifyScheme.GetMoveIndex().GetTablePath()};
        case NKikimrSchemeOp::ESchemeOpCreateCdcStream:
            return {JoinPath({workingDir, modifyScheme.GetCreateCdcStream().GetTableName()})};
        case NKikimrSchemeOp::ESchemeOpAlterCdcStream:
            return {JoinPath({workingDir, modifyScheme.GetAlterCdcStream().GetTableName()})};
        case NKikimrSchemeOp::ESchemeOpDropCdcStream:
            return {JoinPath({workingDir, modifyScheme.GetDropCdcStream().GetTableName()})};
        case NKikimrSchemeOp::ESchemeOpAlterSequence:
            return {JoinPath({workingDir, modifyScheme.GetSequence().GetName()})};
        case NKikimrSchemeOp::ESchemeOpAlterReplication:
        case NKikimrSchemeOp::ESchemeOpAlterTransfer:
            return {JoinPath({workingDir, modifyScheme.GetAlterReplication().GetName()})};
        default:
            break;
    }

    TVector<TString> paths = NSchemeShard::MakeAuditLogFragment(modifyScheme).Paths;
    if (HasRelativeAuditPath(modifyScheme.GetOperationType())) {
        for (auto& path : paths) {
            path = JoinPath({workingDir, path});
        }
    }
    return paths;
}

TVector<TDdlTarget> FindTargets(ui64 schemeShardId, const TModifyScheme& modifyScheme) {
    if (const auto pathId = FindRequestedPathId(schemeShardId, modifyScheme)) {
        return {MakePathIdTarget(*pathId)};
    }
    TVector<TDdlTarget> targets;
    for (const auto& path : FindPaths(modifyScheme)) {
        if (!path.empty()) {
            targets.push_back(MakePathTarget(path));
        }
    }
    return targets;
}

TModifyScheme MakeApplyIndexBuild(const NKikimrIndexBuilder::TEvCreateRequest& request) {
    const auto& settings = request.GetSettings();
    TModifyScheme modifyScheme;
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpApplyIndexBuild);
    auto& applyIndexBuild = *modifyScheme.MutableApplyIndexBuild();
    applyIndexBuild.SetTablePath(settings.source_path());
    applyIndexBuild.SetBuildIndexId(request.GetTxId());
    if (settings.has_index()) {
        applyIndexBuild.SetIndexName(settings.index().name());
    }
    if (settings.has_column_build_operation()) {
        *modifyScheme.MutableInitiateColumnBuild() = settings.column_build_operation();
    }
    return modifyScheme;
}

TModifyScheme MakeRebuiltIndexMove(const NKikimrIndexBuilder::TEvCreateRequest& request) {
    TModifyScheme modifyScheme;
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpMoveIndex);
    auto& moveIndex = *modifyScheme.MutableMoveIndex();
    moveIndex.SetTablePath(request.GetSettings().source_path());
    moveIndex.SetSrcPath(TStringBuilder() << "__ydb_rebuild_" << request.GetTxId());
    moveIndex.SetDstPath(request.GetSettings().index().name());
    moveIndex.SetAllowOverwrite(true);
    return modifyScheme;
}

TModifyScheme MakeAlterColumnConstraint(const NKikimrSetColumnConstraint::TEvCreateRequest& request) {
    const TString tablePath = request.GetSettings().GetTablePath();
    TModifyScheme modifyScheme;
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
    modifyScheme.SetWorkingDir(TString(ExtractParent(tablePath)));
    auto& alterTable = *modifyScheme.MutableAlterTable();
    alterTable.SetName(TString(ExtractBase(tablePath)));
    for (const auto& name : request.GetSettings().GetNotNullColumns()) {
        auto& column = *alterTable.AddColumns();
        column.SetName(name);
        column.SetNotNull(true);
    }
    return modifyScheme;
}

TVector<TModifyScheme> GetModifySchemes(const TEvForwardDdl& request) {
    switch (request.GetDdlCase()) {
        case TEvForwardDdl::kModifyScheme:
            return {
                request.GetModifyScheme().GetTransaction().begin(),
                request.GetModifyScheme().GetTransaction().end(),
            };
        case TEvForwardDdl::kCreateIndexBuild:
            return {request.GetCreateIndexBuild().GetSettings().is_rebuild()
                ? MakeRebuiltIndexMove(request.GetCreateIndexBuild())
                : MakeApplyIndexBuild(request.GetCreateIndexBuild())};
        case TEvForwardDdl::kSetColumnConstraint:
            return {MakeAlterColumnConstraint(request.GetSetColumnConstraint())};
        case TEvForwardDdl::kCreateImport:
        case TEvForwardDdl::DDL_NOT_SET:
            return {};
    }
}

}

ui64 GetDdlTxId(const TEvForwardDdl& request) {
    switch (request.GetDdlCase()) {
        case TEvForwardDdl::kModifyScheme:
            return request.GetModifyScheme().GetTxId();
        case TEvForwardDdl::kCreateIndexBuild:
            return request.GetCreateIndexBuild().GetTxId();
        case TEvForwardDdl::kSetColumnConstraint:
            return request.GetSetColumnConstraint().GetTxId();
        case TEvForwardDdl::kCreateImport:
            return request.GetCreateImport().GetTxId();
        case TEvForwardDdl::DDL_NOT_SET:
            return 0;
    }
}

TVector<TString> GetDdlDirectories(const TEvForwardDdl& request) {
    TVector<TString> directories;
    if (request.HasCreateImport()) {
        directories.push_back(CanonizePath(request.GetCreateImport().GetDatabaseName()));
    }
    for (const auto& modifyScheme : GetModifySchemes(request)) {
        if (!modifyScheme.GetWorkingDir().empty()) {
            directories.push_back(CanonizePath(modifyScheme.GetWorkingDir()));
        }
        for (const auto& target : FindTargets(request.GetSchemeShardId(), modifyScheme)) {
            if (target.HasPath()) {
                directories.push_back(TString(ExtractParent(target.GetPath())));
            }
        }
    }
    return directories;
}

TDdlIntent MakeDdlIntent(const TEvForwardDdl& request, const NKikimrScheme::TTxEventPath& database) {
    TDdlIntent intent;
    intent.SetSchemeShardId(request.GetSchemeShardId());
    intent.SetIsLongOperation(!request.HasModifyScheme());
    intent.SetNeedsResync(request.HasCreateImport());
    for (auto& modifyScheme : GetModifySchemes(request)) {
        if (IsInternalOperation(modifyScheme)) {
            continue;
        }
        if (CreatesUnnamedObjects(modifyScheme)) {
            intent.SetNeedsResync(true);
        }
        auto& change = *intent.AddChanges();
        for (auto& target : FindTargets(request.GetSchemeShardId(), modifyScheme)) {
            *change.AddTargets() = std::move(target);
        }
        auto& txEvent = *change.MutableTxEvent();
        txEvent.SetTxId(GetDdlTxId(request));
        txEvent.SetOperationType(static_cast<ui32>(modifyScheme.GetOperationType()));
        *txEvent.MutableDatabase() = database;
        for (const auto& field : NSchemeShard::ClearTxEventSecrets(modifyScheme)) {
            txEvent.AddClearedFields(field);
        }
        *txEvent.MutableModifyScheme() = std::move(modifyScheme);
    }
    return intent;
}

TVector<TString> GetExclusivePaths(const TDdlIntent& intent) {
    TVector<TString> paths;
    for (const auto& change : intent.GetChanges()) {
        for (const auto& target : change.GetTargets()) {
            paths.push_back(target.HasPath()
                ? target.GetPath()
                : TPathId::FromProto(target.GetPathId()).ToString());
        }
        const auto& modifyScheme = change.GetTxEvent().GetModifyScheme();
        if (IsIndexTableAlter(modifyScheme)) {
            paths.push_back(TString(ExtractParent(CanonizePath(modifyScheme.GetWorkingDir()))));
        }
    }
    return paths;
}

}
