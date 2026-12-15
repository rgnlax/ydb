#pragma once

#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/scheme_object_events/protos/events.pb.h>
#include <ydb/library/actors/core/actor.h>

#include <functional>

namespace NKikimr::NWorkloadManager {

TString GetClassifierOutboxPath();
TString GetClassifierRejectedPath();
TString GetClassifierQuarantinePath();
TString GetClassifierPoolDropsPath();
TString GetClassifierOwnersPath();
TString GetClassifierProgressPath();
TString GetClassifierPoolDrainsPath();

inline constexpr TStringBuf UnconfirmedPoolDrop = "Cannot attach classifier because an earlier resource pool drop has no confirmed outcome";

struct TPoolDrainResult {
    TPathId PathId;
    TString Error;
    bool Missing = false;

    bool BindDrop(NKikimrSchemeOp::TModifyScheme& request) const;
};

NActors::IActor* CreatePoolDrainBarrier(const TString& database, const TString& databaseId, const TString& poolId, ui64 token,
    std::function<void(TPoolDrainResult)> callback);

NActors::IActor* CreateReleasePoolDrop(const TString& databaseId, const TString& poolId, ui64 token,
    std::function<void()> callback);

NActors::IActor* CreateClassifierPublisher();

void ApplyClassifierEvent(const NKikimrSchemeObjectEvents::TApplyClassifier& request,
    std::function<void(const TString&, bool)> onResult);

}
