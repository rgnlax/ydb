#pragma once

#include <ydb/core/base/events.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/ddl_gateway/protos/ddl_journal.pb.h>
#include <ydb/library/actors/core/event_local.h>

#include <util/generic/vector.h>

namespace NKikimr::NDdlGateway {

struct TEvDdlJournal {
    enum EEv {
        EvResolveDatabases = EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 256,
        EvSaveIntent,
        EvIntentSaved,
        EvDdlAccepted,
        EvDdlFinished,
        EvWaitingDdlExpired,
        EvDelayedDdlsExpired,
    };

    struct TEvResolveDatabases : public NActors::TEventLocal<TEvResolveDatabases, EvResolveDatabases> {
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

    struct TEvDelayedDdlsExpired : public NActors::TEventLocal<TEvDelayedDdlsExpired, EvDelayedDdlsExpired> {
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
