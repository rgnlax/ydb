#pragma once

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

protected:
    TString BuildStreamPath() const override;
};

TString GetEventsSourceDatabase(const NKikimrReplication::TReplicationConfig& config, const TString& database);
TString MakeEventsTargetSrcPath(const NKikimrReplication::TReplicationConfig& config, const TString& database);

IActor* CreateSchemeObjectEventsDstCreator(const TActorId& parent, ui64 rid, ui64 tid);

}
