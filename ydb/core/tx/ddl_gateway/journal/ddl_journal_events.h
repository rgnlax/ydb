#pragma once

#include <ydb/core/base/events.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/ddl_gateway/journal/resync_objects.h>
#include <ydb/core/tx/ddl_gateway/protos/ddl_journal.pb.h>
#include <ydb/library/actors/core/event_local.h>

#include <util/generic/vector.h>

namespace NKikimr::NDdlGateway {

struct TEvDdlJournal {
    enum EEv {
        EvFindDatabases = EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 256,
        EvSaveIntent,
        EvIntentSaved,
        EvDdlAccepted,
        EvDdlFinished,
        EvWaitingDdlExpired,
        EvDelayedDdlExpired,
        EvResyncListed,
        EvResyncStartExpired,
    };

    struct TEvFindDatabases : public NActors::TEventLocal<TEvFindDatabases, EvFindDatabases> {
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
        TEvResyncListed(ui64 schemeShardId, TResyncObjectsPtr objects)
            : SchemeShardId(schemeShardId)
            , Objects(std::move(objects))
        {
        }

        const ui64 SchemeShardId;
        const TResyncObjectsPtr Objects;
    };

    struct TEvResyncStartExpired : public NActors::TEventLocal<TEvResyncStartExpired, EvResyncStartExpired> {
        TEvResyncStartExpired(ui64 schemeShardId, ui64 startId)
            : SchemeShardId(schemeShardId)
            , StartId(startId)
        {
        }

        const ui64 SchemeShardId;
        const ui64 StartId;
    };

    struct TEvDdlFinished : public NActors::TEventLocal<TEvDdlFinished, EvDdlFinished> {
        TEvDdlFinished(ui64 txId, TVector<NKikimrScheme::TTxEvent> txEvents)
            : TxId(txId)
            , TxEvents(std::move(txEvents))
        {
        }

        const ui64 TxId;
        const TVector<NKikimrScheme::TTxEvent> TxEvents;
    };
};

}
