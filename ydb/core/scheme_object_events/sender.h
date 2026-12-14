#pragma once

#include "outbox.h"

#include <ydb/library/actors/core/actor.h>

namespace NKikimr::NSchemeObjectEvents {

TString MakeEventsTopicPath(const TString& database);

IActor* CreateEventSender(const TActorId& owner, ui64 producerId, const TString& topicPath, TVector<TOutboxRecord> records);

}
