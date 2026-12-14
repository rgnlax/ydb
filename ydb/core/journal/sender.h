#pragma once

#include "outbox.h"

#include <ydb/library/actors/core/actor.h>

namespace NKikimr::NJournal {

TString MakeJournalPath(const TString& database);

IActor* CreateJournalSender(const TActorId& owner, ui64 producerId, const TString& topicPath, TVector<TOutboxRecord> records);

}
