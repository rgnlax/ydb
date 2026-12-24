#pragma once

#include "model.h"
#include "repository.h"
#include "request_repository.h"

#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_identificators.h>

#include <ydb/library/actors/core/actor.h>

#include <util/datetime/base.h>
#include <util/generic/vector.h>

#include <optional>

namespace NKikimr::NIceDb {
    class TNiceDb;
}

namespace NKikimr::NSchemeShard {

class TSchemeShard;
struct TOperation;

struct TTxEventLogControls {
    TControlWrapper MaxEntries;
    TControlWrapper MaxBytes;
    TControlWrapper MaxBatchSize;
    TControlWrapper MaxBatchBytes;
    TControlWrapper MaxEventBytes;
    TControlWrapper ReadEnabled;
    TControlWrapper ReadIntervalDelayMs;

    TTxEventLogControls();
    void Register(TIntrusivePtr<NKikimr::TControlBoard>& icb);
    TTxEventLogSettings Snapshot() const;
};

class TTxEventLogService {
public:
    TTxEventLogService(
        TSchemeShard& self,
        TTxEventLog log,
        const TTxEventLogRepository& repository,
        const TTxEventLogControls& controls);

    void StartGeneration(NIceDb::TNiceDb& db);
    bool LoadRequests(NIceDb::TNiceDb& db);

    void SaveRequests(
        NIceDb::TNiceDb& db,
        const NKikimrScheme::TEvModifySchemeTransaction& record,
        TOperation& operation);

    TVector<NKikimrScheme::TTxEvent> RegisterOperation(
        NIceDb::TNiceDb& db,
        TOperation& operation,
        const NActors::TActorContext& ctx);

    void PublishTxEvents(
        const TVector<NKikimrScheme::TTxEvent>& events,
        const NActors::TActorContext& ctx);

    void ReadEventBatch(
        TEvSchemeShard::TEvReadTxEvents::TPtr& ev,
        const NActors::TActorContext& ctx);

    void StartResync(
        TEvSchemeShard::TEvStartTxEventResync::TPtr& ev,
        const NActors::TActorContext& ctx);

    void ReadResyncTxEvents(
        TEvSchemeShard::TEvReadResyncTxEvents::TPtr& ev,
        const NActors::TActorContext& ctx);

    void StartStaleEventsCleanup(const NActors::TActorContext& ctx);

    void DisconnectPipe(const NActors::TActorId& pipeServerId);

private:
    struct TWaitingReader {
        NActors::TActorId ActorId;
        NActors::TActorId PipeServerId;
        ui64 Cookie = 0;
    };

    struct TResync {
        ui64 SeqNo = 0;
        ui64 NextSeqNo = 0;
        TVector<NKikimrSchemeOp::TAlterLogin> Logins;
        TVector<TPathId> PathIds;

        ui64 CountItems() const {
            return Logins.size() + PathIds.size();
        }
    };

    struct TTxReadEventBatch;
    struct TTxStartResync;
    struct TTxReadResyncTxEvents;
    struct TTxDeleteStaleEvents;

    bool IsPartRecorded(const TOperation& operation, TSubTxId partId) const;
    bool HasPartWithoutRequest(
        const TOperation& operation,
        const TVector<NKikimrScheme::TTxEventRequest>& requests) const;
    bool FitsLimits(const NIceDb::TNiceDb& db, ui64 recordBytes) const;
    void SkipTxEvent(NIceDb::TNiceDb& db);

    void ReleaseReplacedReader(const NActors::TActorId& newReader, const NActors::TActorContext& ctx);
    ui64 ComputeThrottleDelayMs(TInstant now, const TTxEventLogSettings& settings) const;
    void SendOverloaded(
        const NActors::TActorId& recipient,
        ui64 cookie,
        ui64 retryAfterMs,
        const NActors::TActorContext& ctx) const;
    void SendBatch(
        const NActors::TActorId& recipient,
        ui64 cookie,
        NKikimrScheme::TEvTxEventsBatch::EStatus status,
        TVector<NKikimrScheme::TTxEvent> events,
        ui64 startSeqNo,
        ui64 endSeqNo,
        ui64 retryAfterMs,
        const NActors::TActorContext& ctx) const;

    TSchemeShard& Self;
    TTxEventLog Log;
    const TTxEventLogRepository& Repository;
    const TTxEventRequestRepository RequestRepository;
    const TTxEventLogControls& Controls;
    std::optional<TWaitingReader> WaitingReader;
    std::optional<TResync> Resync;
    TInstant LastReadAt;
    NActors::TActorId InFlightReadPipeServerId;
    bool InFlightReadDisconnected = false;
    bool ReadInFlight = false;
    bool CleanupInFlight = false;
};

}
