#include "model.h"

#include <util/generic/algorithm.h>
#include <util/generic/ylimits.h>

#include <algorithm>
#include <utility>

namespace NKikimr::NSchemeShard {

TTxEventLog::TTxEventLog(const TTxEventLogHeader& header)
    : Header(header)
    , Activated(true)
{
    Header.FirstStoredSeqNo = std::max<ui64>(1, Header.FirstStoredSeqNo);
    Header.StartSeqNo = std::max<ui64>(1, Header.StartSeqNo);
    Header.EndSeqNo = std::max(Header.StartSeqNo, Header.EndSeqNo);
    Header.EndBytes = std::max(Header.StartBytes, Header.EndBytes);
    if (Header.Overflowed) {
        Header.ResyncRequired = true;
        ForgetUnconfirmedEvents();
    }
}

void TTxEventLog::StartGeneration(ui64 generation) {
    const bool isPreviousSkipped = Header.Generation + 1 != generation;
    Header.Generation = generation;
    if (!Activated) {
        return;
    }
    HeaderDirty = true;
    if (isPreviousSkipped && !Header.Overflowed) {
        SkipTxEvent();
    }
}

bool TTxEventLog::HasSpaceFor(ui64 eventBytes, const TTxEventLogSettings& settings) const {
    if (Header.StartSeqNo == Header.EndSeqNo) {
        return true;
    }
    return Header.EndSeqNo - Header.StartSeqNo < settings.MaxEntries
        && Header.EndBytes - Header.StartBytes + eventBytes <= settings.MaxBytes;
}

void TTxEventLog::ForgetUnconfirmedEvents() {
    Header.StartSeqNo = Header.EndSeqNo;
    Header.StartBytes = Header.EndBytes;
}

void TTxEventLog::ReopenAfterOverflow() {
    Header.Overflowed = false;
    ResyncPositionReported = true;
    HeaderDirty = true;
}

std::optional<NKikimrScheme::TTxEvent> TTxEventLog::RegisterTxEvent(
    NKikimrScheme::TTxEvent event,
    const TTxEventLogSettings& settings)
{
    if (Header.Overflowed) {
        return std::nullopt;
    }

    event.SetSeqNo(Header.EndSeqNo);
    const ui64 eventBytes = event.ByteSizeLong();
    if (!HasSpaceFor(eventBytes, settings)) {
        ForgetUnconfirmedEvents();
        Header.Overflowed = true;
        Header.ResyncRequired = true;
        ResyncPositionReported = false;
        HeaderDirty = true;
        return std::nullopt;
    }

    ++Header.EndSeqNo;
    Header.EndBytes += eventBytes;

    Activated = true;
    PendingChanges.InsertedEvents.push_back({event, Header.EndBytes});
    HeaderDirty = true;
    return event;
}

void TTxEventLog::ConfirmSentUpTo(ui64 seqNo, ui64 confirmedBytes, const TTxEventLogSettings& settings) {
    if (Header.Overflowed || seqNo < Header.StartSeqNo) {
        return;
    }

    const ui64 candidateStart = seqNo == Max<ui64>() ? Header.EndSeqNo : seqNo + 1;
    const ui64 newStart = std::min(candidateStart, Header.EndSeqNo);
    if (newStart <= Header.StartSeqNo) {
        return;
    }

    Header.StartSeqNo = newStart;
    Header.StartBytes = Header.StartSeqNo == Header.EndSeqNo ? Header.EndBytes : confirmedBytes;
    HeaderDirty = true;
    DeleteStaleEvents(settings.MaxBatchSize);
}

void TTxEventLog::DeleteStaleEvents(ui64 maxDeleteCount) {
    if (!HasStaleEvents()) {
        return;
    }

    const ui64 deleteCount = std::min(Header.StartSeqNo - Header.FirstStoredSeqNo, std::max<ui64>(1, maxDeleteCount));
    if (PendingChanges.DeleteFromSeqNo == 0) {
        PendingChanges.DeleteFromSeqNo = Header.FirstStoredSeqNo;
    }
    Header.FirstStoredSeqNo += deleteCount;
    PendingChanges.DeleteToSeqNo = Header.FirstStoredSeqNo - 1;
    HeaderDirty = true;
}

void TTxEventLog::Activate() {
    if (Activated) {
        return;
    }
    Activated = true;
    HeaderDirty = true;
}

bool TTxEventLog::SkipTxEvent() {
    if (!Activated || (Header.ResyncRequired && !ResyncPositionReported)) {
        return false;
    }
    ++Header.EndSeqNo;
    ForgetUnconfirmedEvents();
    Header.ResyncRequired = true;
    ResyncPositionReported = false;
    HeaderDirty = true;
    return true;
}

ui64 TTxEventLog::StartResync(ui64 maxObjectCount, ui64 minSeqNo) {
    const ui64 resyncSeqNo = std::max(Header.EndSeqNo, minSeqNo);
    Header.EndSeqNo = resyncSeqNo + maxObjectCount / MaxObjectsPerSeqNo + 1;
    ForgetUnconfirmedEvents();
    Header.Overflowed = false;
    Header.ResyncRequired = true;
    ResyncPositionReported = true;
    Activated = true;
    HeaderDirty = true;
    return resyncSeqNo;
}

void TTxEventLog::ReportResyncPosition() {
    ResyncPositionReported = true;
}

void TTxEventLog::RequireResync() {
    if (Header.ResyncRequired) {
        return;
    }
    Header.ResyncRequired = true;
    HeaderDirty = true;
}

void TTxEventLog::CompleteResync() {
    if (Header.Overflowed || !Header.ResyncRequired) {
        return;
    }
    Header.ResyncRequired = false;
    HeaderDirty = true;
}

TTxEventLogChanges TTxEventLog::TakeChanges() {
    auto changes = std::exchange(PendingChanges, {});
    EraseIf(changes.InsertedEvents, [&](const auto& inserted) {
        return inserted.Event.GetSeqNo() < Header.StartSeqNo;
    });
    if (std::exchange(HeaderDirty, false)) {
        changes.Header = Header;
    }
    return changes;
}

ui64 TTxEventLog::GetStartSeqNo() const {
    return Header.StartSeqNo;
}

ui64 TTxEventLog::GetEndSeqNo() const {
    return Header.EndSeqNo;
}

bool TTxEventLog::IsOverflowed() const {
    return Header.Overflowed;
}

bool TTxEventLog::IsResyncRequired() const {
    return Header.ResyncRequired;
}

bool TTxEventLog::HasStaleEvents() const {
    return Header.FirstStoredSeqNo < Header.StartSeqNo;
}

}
