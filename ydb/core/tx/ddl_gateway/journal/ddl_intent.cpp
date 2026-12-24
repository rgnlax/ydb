#include "ddl_intent.h"

#include <ydb/core/base/path.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/schemeshard/schemeshard_audit_log_fragment.h>
#include <ydb/core/tx/schemeshard/tx_event_log/sensitive_fields.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <util/string/builder.h>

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

TVector<TDdlTarget> FindTargets(ui64 schemeShardId, const TModifyScheme& modifyScheme) {
    if (modifyScheme.HasDrop() && modifyScheme.GetDrop().GetName().empty() && modifyScheme.GetDrop().HasId()) {
        return {MakePathIdTarget(TPathId(schemeShardId, modifyScheme.GetDrop().GetId()))};
    }
    if (modifyScheme.GetAlterTable().GetName().empty() && modifyScheme.GetAlterTable().HasPathId()) {
        return {MakePathIdTarget(TPathId::FromProto(modifyScheme.GetAlterTable().GetPathId()))};
    }
    if (modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateColumnTable) {
        return {MakePathTarget(JoinPath({modifyScheme.GetWorkingDir(), modifyScheme.GetCreateColumnTable().GetName()}))};
    }
    if (modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpApplyIndexBuild) {
        return {MakePathTarget(modifyScheme.GetApplyIndexBuild().GetTablePath())};
    }

    TVector<TDdlTarget> targets;
    for (const auto& path : NSchemeShard::MakeAuditLogFragment(modifyScheme).Paths) {
        if (path.empty()) {
            continue;
        }
        targets.push_back(MakePathTarget(HasRelativeAuditPath(modifyScheme.GetOperationType())
            ? JoinPath({modifyScheme.GetWorkingDir(), path})
            : path));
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
    if (settings.is_rebuild()) {
        applyIndexBuild.SetIndexName(TStringBuilder() << "__ydb_rebuild_" << request.GetTxId());
    } else if (settings.has_index()) {
        applyIndexBuild.SetIndexName(settings.index().name());
    }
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
            return {MakeApplyIndexBuild(request.GetCreateIndexBuild())};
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

TDdlIntent MakeDdlIntent(const TEvForwardDdl& request, const NKikimrScheme::TTxEventPath& database) {
    TDdlIntent intent;
    intent.SetSchemeShardId(request.GetSchemeShardId());
    intent.SetIsLongOperation(!request.HasModifyScheme());
    for (auto& modifyScheme : GetModifySchemes(request)) {
        if (IsInternalOperation(modifyScheme)) {
            continue;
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
    }
    return paths;
}

}
