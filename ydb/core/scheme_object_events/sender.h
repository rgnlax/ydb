#pragma once

#include "outbox.h"

#include <ydb/library/actors/core/actor.h>

namespace NKikimr::NSchemeObjectEvents {

struct TEventTopicIdentity {
    TPathId Domain;
    TPathId Topic;

    bool operator==(const TEventTopicIdentity&) const = default;
};

IActor* CreateEventSender(const TActorId& owner, ui64 producerId, const TString& topicPath, TVector<TOutboxRecord> records,
    TPathId waitForNode = {}, TEventTopicIdentity expectedTopic = {});

}
