#include "scheme_object_event_handlers.h"

#include <ydb/core/base/path.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/library/aclib/aclib.h>

namespace NKikimr::NReplication::NController {

namespace {

NKikimrSchemeOp::TModifyScheme MakeOperation(NKikimrSchemeOp::EOperationType type, const TString& dstPath) {
    NKikimrSchemeOp::TModifyScheme tx;
    tx.SetOperationType(type);
    tx.SetWorkingDir(TString(ExtractParent(dstPath)));
    return tx;
}

class TGrantsAlteredHandler: public ISchemeObjectEventHandler {
public:
    NKikimrSchemeOp::TModifyScheme BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NACLib::TDiffACL diff;
        diff.ClearAccess();
        for (const auto& ace : event.GetGrantsAltered().GetAcl().GetACE()) {
            diff.AddAccess(ace);
        }

        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpModifyACL, dstPath);
        auto& modify = *tx.MutableModifyACL();
        modify.SetName(TString(ExtractBase(dstPath)));
        modify.SetDiffACL(diff.SerializeAsString());
        return tx;
    }
};

} // anonymous namespace

const ISchemeObjectEventHandler* FindSchemeObjectEventHandler(NKikimrSchemeObjectEvents::TEvent::ChangeCase change) {
    static const TGrantsAlteredHandler grantsAltered;

    switch (change) {
    case NKikimrSchemeObjectEvents::TEvent::kGrantsAltered:
        return &grantsAltered;
    default:
        return nullptr;
    }
}

}
