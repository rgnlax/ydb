#include "resync_list.h"

#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>
#include <ydb/core/tx/schemeshard/tx_event_log/create_operation.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>

#include <algorithm>

namespace NKikimr::NDdlGateway {

namespace {

using NKikimrScheme::TTxEventObject;
using TPathIdToObject = THashMap<TPathId, TTxEventObject>;

bool IsListed(const TTxEventObject& object) {
    return !object.HasParentPathType() && NSchemeShard::FindCreateOperation(object.GetPathType());
}

bool DependsOnOtherObjects(const TTxEventObject& object) {
    switch (object.GetPathType()) {
        case NKikimrSchemeOp::EPathTypeExternalTable:
        case NKikimrSchemeOp::EPathTypeStreamingQuery:
        case NKikimrSchemeOp::EPathTypeTransfer:
        case NKikimrSchemeOp::EPathTypeView:
            return true;
        default:
            return false;
    }
}

void ApplyRecordedChange(const TTxEventObject& change, TPathIdToObject& objects) {
    const auto txType = static_cast<NSchemeShard::ETxType>(change.GetTxType());
    if (txType == NSchemeShard::TxMoveTable) {
        objects.erase(TPathId::FromProto(change.GetSourcePathId()));
    }
    const auto pathId = TPathId::FromProto(change.GetPathId());
    if (change.HasTxType() && NSchemeShard::IsDrop(txType)) {
        objects.erase(pathId);
    } else if (IsListed(change)) {
        objects.insert_or_assign(pathId, change);
    }
}

void RestoreStateBefore(const TVector<NKikimrDdlGateway::TDdlIntent>& runningDdls, TPathIdToObject& objects) {
    THashMap<TString, TPathId> pathToPathIdBefore;
    for (const auto& ddl : runningDdls) {
        for (const auto& change : ddl.GetChanges()) {
            for (const auto& target : change.GetTargets()) {
                const auto& before = target.GetObjectBefore();
                const auto pathId = target.HasObjectBefore() ? TPathId::FromProto(before.GetPathId()) : TPathId();
                pathToPathIdBefore.emplace(target.HasPath() ? target.GetPath() : before.GetPath(), pathId);
                if (target.HasObjectBefore() && IsListed(before)) {
                    objects.emplace(pathId, before);
                }
            }
        }
    }
    EraseNodesIf(objects, [&](const auto& item) {
        const auto* pathIdBefore = pathToPathIdBefore.FindPtr(item.second.GetPath());
        return pathIdBefore && *pathIdBefore != item.first;
    });
}

}

TResyncList MakeResyncList(
    const TVector<TTxEventObject>& listedObjects,
    const TVector<TTxEventObject>& recordedChanges,
    const TVector<NKikimrDdlGateway::TDdlIntent>& runningDdls)
{
    TPathIdToObject pathIdToObject;
    for (const auto& object : listedObjects) {
        pathIdToObject.emplace(TPathId::FromProto(object.GetPathId()), object);
    }
    for (const auto& change : recordedChanges) {
        ApplyRecordedChange(change, pathIdToObject);
    }
    RestoreStateBefore(runningDdls, pathIdToObject);

    TVector<const TTxEventObject*> objects;
    for (const auto& [_, object] : pathIdToObject) {
        objects.push_back(&object);
    }
    SortBy(objects, [](const auto* object) { return object->GetPath(); });
    std::stable_partition(objects.begin(), objects.end(), [](const auto* object) {
        return !DependsOnOtherObjects(*object);
    });

    TResyncList list;
    for (const auto* object : objects) {
        auto& path = list.emplace_back();
        path.SetPath(object->GetPath());
        *path.MutablePathId() = object->GetPathId();
    }
    return list;
}

}
