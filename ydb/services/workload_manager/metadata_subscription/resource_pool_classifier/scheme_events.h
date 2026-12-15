#pragma once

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

NActors::IActor* CreatePoolDrainBarrier(const TString& database, const TString& databaseId, const TString& poolId, ui64 token,
    std::function<void(const TString&)> callback);

NActors::IActor* CreateReleasePoolDrop(const TString& databaseId, const TString& poolId, ui64 token,
    std::function<void()> callback);

NActors::IActor* CreateClassifierPublisher();

void ApplyClassifierEvent(const NKikimrSchemeObjectEvents::TApplyClassifier& request,
    std::function<void(const TString&, bool)> onResult);

}
