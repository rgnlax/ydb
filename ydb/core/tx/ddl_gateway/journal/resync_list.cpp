#include "object_change.h"
#include "resync_list.h"

#include <ydb/core/base/path.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/schemeshard/tx_event_log/create_operation.h>

#include <util/generic/hash_set.h>
#include <util/generic/map.h>

#include <utility>

namespace NKikimr::NDdlGateway {

namespace {

using NKikimrDdlGateway::TDdlChange;
using NKikimrSchemeOp::EPathType;

using TPathToType = TMap<std::pair<TString, TPathId>, EPathType>;

bool DependsOnOtherObjects(EPathType pathType) {
    switch (pathType) {
        case NKikimrSchemeOp::EPathTypeExternalTable:
        case NKikimrSchemeOp::EPathTypeStreamingQuery:
        case NKikimrSchemeOp::EPathTypeTransfer:
        case NKikimrSchemeOp::EPathTypeView:
            return true;
        default:
            return false;
    }
}

bool RemovesObjects(const TDdlChange& change) {
    const auto operationType = change.GetTxEvent().GetModifyScheme().GetOperationType();
    return operationType == NKikimrSchemeOp::ESchemeOpMoveTable || IsDropDdl(operationType);
}

void AddObjectsBefore(const TDdlChange& change, TVector<TListedObject>& objects) {
    for (const auto& target : change.GetTargets()) {
        const auto& before = target.GetObjectBefore();
        const bool isListed = target.HasObjectBefore()
            && !target.HasDatabaseBefore()
            && NSchemeShard::FindCreateOperation(before.GetPathType());
        if (isListed) {
            objects.push_back({before, target.GetCreateTxIdBefore()});
        }
    }
}

TResyncList MakeOrderedList(const TPathToType& pathToType) {
    THashSet<TString> tablePaths;
    for (const auto& [path, pathType] : pathToType) {
        if (pathType == NKikimrSchemeOp::EPathTypeTable) {
            tablePaths.insert(path.first);
        }
    }

    TResyncList list;
    TResyncList dependentObjects;
    for (const auto& [path, pathType] : pathToType) {
        if (pathType == NKikimrSchemeOp::EPathTypeSequence && tablePaths.contains(ExtractParent(path.first))) {
            continue;
        }
        auto& item = (DependsOnOtherObjects(pathType) ? dependentObjects : list).emplace_back();
        item.SetPath(path.first);
        path.second.ToProto(item.MutablePathId());
    }
    list.insert(list.end(), dependentObjects.begin(), dependentObjects.end());
    return list;
}

}

TResyncList MakeResyncList(
    const TVector<TListedObject>& listedObjects,
    const TVector<NKikimrDdlGateway::TDdlIntent>& overlappingDdls)
{
    TVector<TListedObject> objects = listedObjects;
    THashSet<ui64> overlappingTxIds;
    for (const auto& ddl : overlappingDdls) {
        for (const auto& change : ddl.GetChanges()) {
            overlappingTxIds.insert(change.GetTxEvent().GetTxId());
            if (RemovesObjects(change)) {
                AddObjectsBefore(change, objects);
            }
        }
    }

    TPathToType pathToType;
    for (const auto& [object, createTxId] : objects) {
        if (!overlappingTxIds.contains(createTxId)) {
            pathToType.emplace(
                std::make_pair(object.GetPath(), TPathId::FromProto(object.GetPathId())),
                object.GetPathType());
        }
    }
    return MakeOrderedList(pathToType);
}

}
