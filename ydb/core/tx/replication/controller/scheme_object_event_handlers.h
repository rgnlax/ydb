#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/scheme_object_events/protos/events.pb.h>

#include <util/generic/string.h>

namespace NKikimr::NReplication::NController {

class ISchemeObjectEventHandler {
public:
    virtual ~ISchemeObjectEventHandler() = default;

    virtual bool RequiresDatabaseRoot() const {
        return false;
    }

    virtual NKikimrSchemeOp::TModifyScheme BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription& dst) const = 0;
};

const ISchemeObjectEventHandler* FindSchemeObjectEventHandler(NKikimrSchemeObjectEvents::TEvent::ChangeCase change);

}
