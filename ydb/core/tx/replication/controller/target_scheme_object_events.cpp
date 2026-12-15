#include "private_events.h"
#include "target_scheme_object_events.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/scheme_object_events/events.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/services/services.pb.h>

#include <util/string/builder.h>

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

void TTargetSchemeObjectEvents::SetColumnReplica(TColumnReplica table) {
    auto& entry = ColumnReplicas[table.Source];
    Reset(entry.Actor);
    if (!table.DstPathId) {
        ColumnReplicas.erase(table.Source);
        return;
    }
    entry.Table = std::move(table);
    entry.Issue.clear();
}

void TTargetSchemeObjectEvents::InvalidateColumnReplica(const TPathId& source) {
    if (auto* entry = ColumnReplicas.FindPtr(source)) {
        Reset(entry->Actor);
    }
}

void TTargetSchemeObjectEvents::SetColumnIssue(const TPathId& source, const TActorId& actor, const TString& issue) {
    auto* entry = ColumnReplicas.FindPtr(source);
    if (entry && actor && entry->Actor == actor) {
        entry->Issue = issue;
    }
}

TVector<TString> TTargetSchemeObjectEvents::GetColumnIssues() const {
    TVector<TString> issues;
    for (const auto& [_, entry] : ColumnReplicas) {
        if (entry.Issue) {
            issues.emplace_back(TStringBuilder() << "Column snapshot for " << entry.Table.DstPath << ": " << entry.Issue);
        }
    }
    return issues;
}

bool TTargetSchemeObjectEvents::IsColumnWorker(const TPathId& source, const TActorId& actor) const {
    const auto* entry = ColumnReplicas.FindPtr(source);
    return entry && actor && entry->Actor == actor;
}

void TTargetSchemeObjectEvents::ProgressColumnReplicas(const TActorContext& ctx) {
    const auto& replication = *GetReplication();
    const auto proxy = replication.GetYdbProxy();
    const bool global = replication.GetConfig().GetConsistencySettings().HasGlobal();
    const bool ready = proxy && replication.GetState() == TReplication::EState::Ready
        && replication.GetDesiredState() == TReplication::EState::Ready && GetDstState() == EDstState::Ready
        && GetStreamState() == EStreamState::Ready && !global;
    for (auto& [_, entry] : ColumnReplicas) {
        if (!ready || entry.Proxy != proxy) {
            Reset(entry.Actor);
        }
        if (global) {
            entry.Issue = "Column table data replication is unavailable in GLOBAL mode";
        }
        if (ready && !entry.Actor) {
            entry.Proxy = proxy;
            entry.Actor = ctx.RegisterWithSameMailbox(CreateColumnSnapshotWorker(
                TReplication::TPtr(GetReplication()), GetId(), entry.Table));
        }
    }
}

void TTargetSchemeObjectEvents::Progress(const TActorContext& ctx) {
    TTargetWithStream::Progress(ctx);
    ProgressColumnReplicas(ctx);
}

void TTargetSchemeObjectEvents::SetDstState(EDstState value) {
    TTargetWithStream::SetDstState(value);
    if (value != EDstState::Ready) {
        for (auto& [_, entry] : ColumnReplicas) {
            Reset(entry.Actor);
        }
    }
}

void TTargetSchemeObjectEvents::Shutdown(const TActorContext& ctx) {
    for (auto& [_, entry] : ColumnReplicas) {
        Reset(entry.Actor);
    }
    TTargetWithStream::Shutdown(ctx);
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
    if (!AppData()->FeatureFlags.GetEnableSchemeObjectEvents() || !config.HasSpecific()) {
        return {};
    }

    return CanonizePath(NSchemeObjectEvents::MakeEventsTopicPath(GetEventsSourceDatabase(config, database)));
}

IActor* CreateSchemeObjectEventsDstCreator(const TActorId& parent, ui64 rid, ui64 tid) {
    return new TSchemeObjectEventsDstCreator(parent, rid, tid);
}

}
