#pragma once

#include "resync_list.h"

#include <ydb/core/base/events.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/ddl_gateway/protos/ddl_journal.pb.h>
#include <ydb/library/actors/core/event_local.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NKikimr::NDdlGateway {

struct TEvDdlJournal {
    enum EEv {
        EvRetrySearch = EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 256,
        EvSaveIntent,
        EvIntentSaved,
        EvDdlAccepted,
        EvDdlFinished,
        EvWaitingDdlExpired,
        EvDelayedDdlExpired,
        EvResyncListed,
    };

    struct TEvRetrySearch : public NActors::TEventLocal<TEvRetrySearch, EvRetrySearch> {
        TEvRetrySearch(const TString& database, ui64 searchNumber)
            : Database(database)
            , SearchNumber(searchNumber)
        {
        }

        const TString Database;
        const ui64 SearchNumber;
    };

    struct TEvSaveIntent : public NActors::TEventLocal<TEvSaveIntent, EvSaveIntent> {
        TEvSaveIntent(ui64 txId, NKikimrDdlGateway::TDdlIntent intent)
            : TxId(txId)
            , Intent(std::move(intent))
        {
        }

        const ui64 TxId;
        const NKikimrDdlGateway::TDdlIntent Intent;
    };

    struct TEvIntentSaved : public NActors::TEventLocal<TEvIntentSaved, EvIntentSaved> {
    };

    struct TEvDdlAccepted : public NActors::TEventLocal<TEvDdlAccepted, EvDdlAccepted> {
        explicit TEvDdlAccepted(ui64 txId)
            : TxId(txId)
        {
        }

        const ui64 TxId;
    };

    struct TEvWaitingDdlExpired : public NActors::TEventLocal<TEvWaitingDdlExpired, EvWaitingDdlExpired> {
        explicit TEvWaitingDdlExpired(ui64 txId)
            : TxId(txId)
        {
        }

        const ui64 TxId;
    };

    struct TEvDelayedDdlExpired : public NActors::TEventLocal<TEvDelayedDdlExpired, EvDelayedDdlExpired> {
        explicit TEvDelayedDdlExpired(ui64 delayedDdlId)
            : DelayedDdlId(delayedDdlId)
        {
        }

        const ui64 DelayedDdlId;
    };

    struct TEvResyncListed : public NActors::TEventLocal<TEvResyncListed, EvResyncListed> {
        TEvResyncListed(ui64 schemeShardId, TVector<TListedObject> objects)
            : SchemeShardId(schemeShardId)
            , Objects(std::move(objects))
        {
        }

        const ui64 SchemeShardId;
        const TVector<TListedObject> Objects;
    };

    struct TEvDdlFinished : public NActors::TEventLocal<TEvDdlFinished, EvDdlFinished> {
        TEvDdlFinished(ui64 txId, TVector<NKikimrScheme::TTxEvent> txEvents, bool needsResync)
            : TxId(txId)
            , TxEvents(std::move(txEvents))
            , NeedsResync(needsResync)
        {
        }

        const ui64 TxId;
        const TVector<NKikimrScheme::TTxEvent> TxEvents;
        const bool NeedsResync;
    };
};

}
