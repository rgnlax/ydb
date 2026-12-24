#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>

#include <util/datetime/base.h>
#include <util/generic/vector.h>
#include <util/system/types.h>

#include <optional>

namespace NKikimr::NSchemeShard {

inline constexpr ui64 MaxObjectsPerSeqNo = 1ull << 18;

struct TTxEventLogSettings {
    ui64 MaxEntries = 100000;
    ui64 MaxBytes = 512ull << 20;
    ui64 MaxBatchSize = 1000;
    ui64 MaxBatchBytes = 16ull << 20;
    ui64 MaxEventBytes = 32ull << 20;
    bool ReadEnabled = true;
    TDuration ReadIntervalDelay = TDuration::Zero();
};

struct TTxEventLogHeader {
    ui64 FirstStoredSeqNo = 1;
    ui64 StartSeqNo = 1;
    ui64 EndSeqNo = 1;
    ui64 StartBytes = 0;
    ui64 EndBytes = 0;
    ui64 Generation = 0;
    bool Overflowed = false;
    bool ResyncRequired = false;
};

struct TTxEventLogChanges {
    struct TInsertedEvent {
        NKikimrScheme::TTxEvent Event;
        ui64 EndBytes = 0;
    };

    TVector<TInsertedEvent> InsertedEvents;
    ui64 DeleteFromSeqNo = 0;
    ui64 DeleteToSeqNo = 0;
    std::optional<TTxEventLogHeader> Header;
};

class TTxEventLog {
public:
    TTxEventLog() = default;
    explicit TTxEventLog(const TTxEventLogHeader& header);

    void StartGeneration(ui64 generation);
    std::optional<NKikimrScheme::TTxEvent> RegisterTxEvent(
        NKikimrScheme::TTxEvent event,
        const TTxEventLogSettings& settings);
    void ConfirmSentUpTo(ui64 seqNo, ui64 confirmedBytes, const TTxEventLogSettings& settings);
    void DeleteStaleEvents(ui64 maxDeleteCount);
    void ReopenAfterOverflow();
    void Activate();
    bool SkipTxEvent();
    ui64 StartResync(ui64 maxObjectCount, ui64 minSeqNo);
    void RequireResync();
    void ReportResyncPosition();
    void CompleteResync();
    TTxEventLogChanges TakeChanges();

    ui64 GetStartSeqNo() const;
    ui64 GetEndSeqNo() const;
    bool IsOverflowed() const;
    bool IsResyncRequired() const;
    bool HasStaleEvents() const;

private:
    bool HasSpaceFor(ui64 eventBytes, const TTxEventLogSettings& settings) const;
    void ForgetUnconfirmedEvents();

    TTxEventLogHeader Header;
    bool ResyncPositionReported = true;
    bool Activated = false;
    bool HeaderDirty = false;
    TTxEventLogChanges PendingChanges;
};

}
