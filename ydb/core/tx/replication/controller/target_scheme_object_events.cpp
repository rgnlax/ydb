#include "private_events.h"
#include "target_scheme_object_events.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/scheme_object_events/events.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/services/services.pb.h>

namespace NKikimr::NReplication::NController {

namespace {

class TSchemeObjectEventsDstCreator: public TActorBootstrapped<TSchemeObjectEventsDstCreator> {
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_CREATOR;
    }

    explicit TSchemeObjectEventsDstCreator(const TActorId& parent, ui64 rid, ui64 tid)
        : Parent(parent)
        , ReplicationId(rid)
        , TargetId(tid)
    {
    }

    void Bootstrap() {
        Send(Parent, new TEvPrivate::TEvCreateDstResult(ReplicationId, TargetId, TPathId(), false));
        PassAway();
    }

private:
    const TActorId Parent;
    const ui64 ReplicationId;
    const ui64 TargetId;

}; // TSchemeObjectEventsDstCreator

} // anonymous namespace

TTargetSchemeObjectEvents::TTargetSchemeObjectEvents(TReplication* replication, ui64 id, const IConfig::TPtr& config)
    : TTargetWithStream(replication, ETargetKind::SchemeObjectEvents, id, config)
{
}

TString TTargetSchemeObjectEvents::BuildStreamConsumerName() const {
    return GetStreamName();
}

TString TTargetSchemeObjectEvents::BuildStreamPath() const {
    return GetSrcPath();
}

TString GetEventsSourceDatabase(const NKikimrReplication::TReplicationConfig& config, const TString& database) {
    const auto& params = config.GetSrcConnectionParams();
    return params.GetDatabase().empty() ? database : params.GetDatabase();
}

TString MakeEventsTargetSrcPath(const NKikimrReplication::TReplicationConfig& config, const TString& database) {
    // The nested task follows its table's change stream. A database-wide
    // subscription would also observe unrelated generations of the same path.
    if (config.GetNestedTableOnly() || !AppData()->FeatureFlags.GetEnableSchemeObjectEvents() || !config.HasSpecific()) {
        return {};
    }

    return CanonizePath(NSchemeObjectEvents::MakeEventsTopicPath(GetEventsSourceDatabase(config, database)));
}

IActor* CreateSchemeObjectEventsDstCreator(const TActorId& parent, ui64 rid, ui64 tid) {
    return new TSchemeObjectEventsDstCreator(parent, rid, tid);
}

}
