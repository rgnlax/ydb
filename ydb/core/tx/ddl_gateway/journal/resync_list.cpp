#include "object_change.h"
#include "resync_list.h"

#include <ydb/core/base/path.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/schemeshard/tx_event_log/create_operation.h>

#include <util/generic/algorithm.h>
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
    return [pathId = TPathId::FromProto(pathId)](const TTxEventObject& object) {
        return TPathId::FromProto(object.GetPathId()) == pathId;
    };
}

class TListedTree {
public:
    TListedTree(const TString& database, const TVector<TTxEventObject>& listedObjects)
        : Database(database)
    {
        for (const auto& object : listedObjects) {
            PathToObjects[object.GetPath()].push_back(object);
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
        AddObjects(false, list);
        AddObjects(true, list);
        return list;
    }

private:
    void RemoveNewObject(const TDdlTarget& target) {
        const auto objects = PathToObjects.find(target.GetPath());
        if (objects != PathToObjects.end()) {
            const auto isOld = IsObject(target.GetObjectBefore().GetPathId());
            EraseIf(objects->second, [&](const auto& object) {
                return !target.HasObjectBefore() || !isOld(object);
            });
        }
    }

    void RestoreOldObject(const TDdlTarget& target) {
        const auto& object = target.GetObjectBefore();
        const bool isListed = target.HasObjectBefore()
            && !target.HasDatabaseBefore()
            && NSchemeShard::FindCreateOperation(object.GetPathType())
            && IsContainer(TString(ExtractParent(object.GetPath())));
        if (!isListed) {
            return;
        }
        auto& objects = PathToObjects[object.GetPath()];
        if (!AnyOf(objects, IsObject(object.GetPathId()))) {
            objects.push_back(object);
        }
    }

    bool IsContainer(const TString& path) const {
        const auto objects = PathToObjects.find(path);
        return path == Database || (objects != PathToObjects.end() && AnyOf(objects->second, HasListedChildren));
    }

    void AddObjects(bool dependent, TResyncList& list) const {
        for (const auto& [_, objects] : PathToObjects) {
            for (const auto& object : objects) {
                if (DependsOnOtherObjects(object) == dependent) {
                    auto& path = list.emplace_back();
                    path.SetPath(object.GetPath());
                    *path.MutablePathId() = object.GetPathId();
                }
            }
        }
    }

    const TString Database;
    TMap<TString, TVector<TTxEventObject>> PathToObjects;
};

}

TResyncList MakeResyncList(
    const TString& database,
    const TVector<TTxEventObject>& listedObjects,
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
