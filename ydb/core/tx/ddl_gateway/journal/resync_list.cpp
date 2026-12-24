#include "object_change.h"
#include "resync_list.h"

#include <ydb/core/base/path.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/schemeshard/tx_event_log/create_operation.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/map.h>

namespace NKikimr::NDdlGateway {

namespace {

using NKikimrDdlGateway::TDdlChange;
using NKikimrDdlGateway::TDdlTarget;
using NKikimrScheme::TTxEventObject;

bool HasListedChildren(const TTxEventObject& object) {
    return object.GetPathType() == NKikimrSchemeOp::EPathTypeDir
        || object.GetPathType() == NKikimrSchemeOp::EPathTypeColumnStore;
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

auto IsObject(const NKikimrProto::TPathID& pathId) {
    return [pathId = TPathId::FromProto(pathId)](const TListedObject& listed) {
        return TPathId::FromProto(listed.Object.GetPathId()) == pathId;
    };
}

class TListedTree {
public:
    TListedTree(const TString& database, const TVector<TListedObject>& listedObjects)
        : Database(database)
    {
        for (const auto& listed : listedObjects) {
            PathToObjects[listed.Object.GetPath()].push_back(listed);
        }
    }

    void UndoChange(const TDdlChange& change) {
        const auto operationType = change.GetTxEvent().GetModifyScheme().GetOperationType();
        if (operationType == NKikimrSchemeOp::ESchemeOpMoveTable && change.TargetsSize() == 2) {
            RemoveNewObject(change.GetTargets(1));
            RestoreOldObject(change.GetTargets(0));
        } else if (IsDropDdl(operationType)) {
            for (const auto& target : change.GetTargets()) {
                RestoreOldObject(target);
            }
        }
    }

    TResyncList MakeList() const {
        TResyncList list;
        TResyncList dependentObjects;
        THashSet<std::pair<TString, ui64>> containers;
        for (const auto& [path, objects] : PathToObjects) {
            const TString parentPath(ExtractParent(path));
            for (const auto& [object, parentLocalPathId] : objects) {
                if (parentPath != Database && !containers.contains(std::make_pair(parentPath, parentLocalPathId))) {
                    continue;
                }
                if (HasListedChildren(object)) {
                    containers.emplace(path, object.GetPathId().GetLocalId());
                }
                auto& item = (DependsOnOtherObjects(object) ? dependentObjects : list).emplace_back();
                item.SetPath(path);
                *item.MutablePathId() = object.GetPathId();
            }
        }
        list.insert(list.end(), dependentObjects.begin(), dependentObjects.end());
        return list;
    }

private:
    void RemoveNewObject(const TDdlTarget& target) {
        const auto objects = PathToObjects.find(target.GetPath());
        if (objects != PathToObjects.end()) {
            const auto isOld = IsObject(target.GetObjectBefore().GetPathId());
            EraseIf(objects->second, [&](const auto& listed) {
                return !target.HasObjectBefore() || !isOld(listed);
            });
        }
    }

    void RestoreOldObject(const TDdlTarget& target) {
        const auto& object = target.GetObjectBefore();
        if (!target.HasObjectBefore() || !NSchemeShard::FindCreateOperation(object.GetPathType())) {
            return;
        }
        auto& objects = PathToObjects[object.GetPath()];
        if (target.HasPath()) {
            objects.clear();
        }
        if (!AnyOf(objects, IsObject(object.GetPathId()))) {
            objects.push_back({object, target.GetParentLocalPathIdBefore()});
        }
    }

    const TString Database;
    TMap<TString, TVector<TListedObject>> PathToObjects;
};

}

TResyncList MakeResyncList(
    const TString& database,
    const TVector<TListedObject>& listedObjects,
    const TVector<NKikimrDdlGateway::TDdlIntent>& overlappingDdls)
{
    TListedTree tree(database, listedObjects);
    for (auto ddl = overlappingDdls.rbegin(); ddl != overlappingDdls.rend(); ++ddl) {
        const auto& changes = ddl->GetChanges();
        for (auto change = changes.rbegin(); change != changes.rend(); ++change) {
            tree.UndoChange(*change);
        }
    }
    return tree.MakeList();
}

}
