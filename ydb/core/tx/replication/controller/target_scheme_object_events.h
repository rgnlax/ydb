#pragma once

#include "column_snapshot.h"
#include "private_events.h"
#include "target_with_stream.h"

namespace NKikimrReplication {
    class TReplicationConfig;
}

namespace NKikimr::NReplication::NController {

class TTargetSchemeObjectEvents: public TTargetWithStream {
public:
    struct TSchemeObjectEventsConfig: public TConfigBase {
        TSchemeObjectEventsConfig(const TString& srcPath, const TString& dstPath)
            : TConfigBase(ETargetKind::SchemeObjectEvents, srcPath, dstPath)
        {}
    };

    explicit TTargetSchemeObjectEvents(TReplication* replication, ui64 id, const IConfig::TPtr& config);

    TString BuildStreamConsumerName() const override;
    void Progress(const TActorContext& ctx) override;
    void Shutdown(const TActorContext& ctx) override;
    void SetDstState(EDstState value) override;

    void SetColumnReplica(TColumnReplica table, TString sessionId = {});
    bool UpdateColumnSession(const TEvPrivate::TEvColumnSession& update, const TActorId& sender);
    void InvalidateColumnReplica(const TPathId& source);
    bool IsColumnWorker(const TPathId& source, const TActorId& actor) const;
    void SetColumnIssue(const TPathId& source, const TActorId& actor, const TString& issue);
    TVector<TString> GetColumnIssues() const;

protected:
    TString BuildStreamPath() const override;

private:
    bool ProgressColumnReplicas(const TActorContext& ctx);

    struct TEntry {
        TColumnReplica Table;
        TActorId Actor;
        TActorId Proxy;
        TString SessionId;
        TActorId Closer;
        TString Issue;
    };
    THashMap<TPathId, TEntry> ColumnReplicas;
};

TString GetEventsSourceDatabase(const NKikimrReplication::TReplicationConfig& config, const TString& database);
TString MakeEventsTargetSrcPath(const NKikimrReplication::TReplicationConfig& config, const TString& database);

IActor* CreateSchemeObjectEventsDstCreator(const TActorId& parent, ui64 rid, ui64 tid);

}
