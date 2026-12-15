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

void TTargetSchemeObjectEvents::SetColumnReplica(TColumnReplica table, TString sessionId) {
    auto& entry = ColumnReplicas[table.Source];
    Reset(entry.Actor);
    Reset(entry.Closer);
    if (!table.DstPathId) {
        ColumnReplicas.erase(table.Source);
        return;
    }
    entry.Table = std::move(table);
    if (sessionId) {
        entry.SessionId = std::move(sessionId);
    }
    entry.Issue.clear();
}

bool TTargetSchemeObjectEvents::UpdateColumnSession(const TEvPrivate::TEvColumnSession& update, const TActorId& sender) {
    auto* entry = ColumnReplicas.FindPtr(update.Source);
    if (!entry || !sender || !update.SessionId) {
        return false;
    }

    using EAction = TEvPrivate::TEvColumnSession::EAction;
    switch (update.Action) {
    case EAction::Attach:
        if (entry->Actor != sender || (entry->SessionId && entry->SessionId != update.SessionId)) {
            return false;
        }
        entry->SessionId = update.SessionId;
        return true;
    case EAction::Restart:
        if (entry->Actor != sender || entry->SessionId != update.SessionId) {
            return false;
        }
        Reset(entry->Actor);
        return true;
    case EAction::Closed:
        if (entry->Closer != sender || entry->SessionId != update.SessionId) {
            return false;
        }
        entry->Closer = {};
        entry->SessionId.clear();
        return true;
    }
    return false;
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

bool TTargetSchemeObjectEvents::ProgressColumnReplicas(const TActorContext& ctx) {
    const auto& replication = *GetReplication();
    const auto proxy = replication.GetYdbProxy();
    const bool global = replication.GetConfig().GetConsistencySettings().HasGlobal();
    const bool enabled = AppData()->FeatureFlags.GetEnableSchemeObjectEvents();
    const bool ready = enabled && proxy && replication.GetState() == TReplication::EState::Ready
        && replication.GetDesiredState() == TReplication::EState::Ready && GetDstState() == EDstState::Ready
        && GetStreamState() == EStreamState::Ready && !global;
    bool draining = false;
    for (auto& [_, entry] : ColumnReplicas) {
        if (!ready || entry.Proxy != proxy) {
            Reset(entry.Actor);
        }
        if (!enabled) {
            entry.Issue = "Column table data replication is disabled by EnableSchemeObjectEvents";
        } else if (global) {
            entry.Issue = "Column table data replication is unavailable in GLOBAL mode";
        }
        if (!entry.Actor && entry.SessionId) {
            if (!entry.Closer) {
                entry.Closer = ctx.Register(CreateColumnSessionCloser(ctx.SelfID, replication.GetId(),
                    GetId(), entry.Table.Source, entry.SessionId));
            }
            draining = true;
            continue;
        }
        if (ready && !entry.Actor) {
            entry.Proxy = proxy;
            entry.Actor = ctx.RegisterWithSameMailbox(CreateColumnSnapshotWorker(
                ctx.SelfID, TReplication::TPtr(GetReplication()), GetId(), entry.Table));
        }
    }
    return ready || !draining;
}

void TTargetSchemeObjectEvents::Progress(const TActorContext& ctx) {
    if (ProgressColumnReplicas(ctx)) {
        TTargetWithStream::Progress(ctx);
    }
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
        Reset(entry.Closer);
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
