#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>

#include <util/datetime/base.h>
#include <util/generic/vector.h>
#include <util/system/types.h>

#include <optional>

namespace NKikimr::NSchemeShard {

class TTxEventLogRepository;

struct TTxEventLogSettings {
    ui64 MaxEntries = 100000;
    ui64 MaxBytes = 512ull << 20;
    ui64 MaxBatchSize = 1000;
    ui64 MaxBatchBytes = 16ull << 20;
    ui64 MaxEventBytes = 32ull << 20;
    bool ReadEnabled = true;
    TDuration ReadIntervalDelay = TDuration::Zero();
};

class TTxEventLog {
public:
    TTxEventLog() = default;
    TTxEventLog(
        ui64 firstStoredSeqNo,
        ui64 startSeqNo,
        ui64 endSeqNo,
        ui64 startBytes,
        ui64 endBytes,
        bool overflowed,
        bool resyncRequired);

    std::optional<NKikimrScheme::TTxEvent> RegisterTxEvent(
        NKikimrScheme::TTxEvent event,
        const TTxEventLogSettings& settings);
    void ConfirmSentUpTo(ui64 seqNo, ui64 confirmedBytes, const TTxEventLogSettings& settings);
    void DeleteStaleEvents(ui64 maxDeleteCount);
    void ReopenAfterOverflow();
    void Activate();
    bool SkipTxEvent();
    void RequireResync();
    void ReportResyncPosition();
    void CompleteResync();

    ui64 GetStartSeqNo() const;
    ui64 GetEndSeqNo() const;
    bool IsOverflowed() const;
    bool IsResyncRequired() const;
    bool HasStaleEvents() const;

private:
    friend class TTxEventLogRepository;

    struct TInsertedEvent {
        NKikimrScheme::TTxEvent Event;
        ui64 EndBytes = 0;
    };

    struct TPendingChanges {
        TVector<TInsertedEvent> InsertedEvents;
        ui64 DeleteFromSeqNo = 0;
        ui64 DeleteToSeqNo = 0;
        bool HeaderDirty = false;
    };

    bool HasSpaceFor(ui64 eventBytes, const TTxEventLogSettings& settings) const;
    void ForgetUnconfirmedEvents();

    ui64 FirstStoredSeqNo = 1;
    ui64 StartSeqNo = 1;
    ui64 EndSeqNo = 1;
    ui64 StartBytes = 0;
    ui64 EndBytes = 0;
    bool Overflowed = false;
    bool ResyncRequired = false;
    bool ResyncPositionReported = true;
    bool Activated = false;
    TPendingChanges PendingChanges;
};

}
