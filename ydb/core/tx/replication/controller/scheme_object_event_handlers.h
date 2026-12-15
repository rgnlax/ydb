#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/scheme_object_events/protos/events.pb.h>

#include <util/generic/string.h>

#include <variant>

namespace NKikimr::NReplication::NController {

using TObjectOperation = std::variant<NKikimrSchemeOp::TModifyScheme, NKikimrKesus::TEvAddQuoterResource,
    NKikimrKesus::TEvUpdateQuoterResource, NKikimrKesus::TEvDeleteQuoterResource,
    NKikimrSchemeObjectEvents::TApplyClassifier, Ydb::Cms::CreateDatabaseRequest, Ydb::Cms::RemoveDatabaseRequest>;

TString MapDatabaseResources(const NKikimrReplication::TReplicationDefaults& config, const TString& endpoint,
    const NKikimrSchemeObjectEvents::TEvent& event, const TString& dstPath, TObjectOperation& operation);

class ISchemeObjectEventHandler {
public:
    virtual ~ISchemeObjectEventHandler() = default;

    virtual bool RequiresDatabaseRoot() const {
        return false;
    }

    virtual TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription& dst) const = 0;
};

const ISchemeObjectEventHandler* FindSchemeObjectEventHandler(NKikimrSchemeObjectEvents::TEvent::ChangeCase change);

}
