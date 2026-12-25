#include "repository.h"

#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tx/schemeshard/schemeshard_schema.h>

#include <util/generic/yexception.h>

#include <algorithm>

namespace NKikimr::NSchemeShard {

TLoadEventLogResult TTxEventLogRepository::LoadEventLogHeader(NIceDb::TNiceDb& db) const {
    auto row = db.Table<Schema::TxEventLog>().Key(HeaderRowKey).Select();
    if (!row.IsReady()) {
        return {false, TTxEventLog()};
    }
    if (!row.IsValid()) {
        return {true, TTxEventLog()};
    }
    TTxEventLogHeader header;
    header.FirstStoredSeqNo = row.GetValueOrDefault<Schema::TxEventLog::FirstStoredSeqNo>(1);
    header.StartSeqNo = row.GetValueOrDefault<Schema::TxEventLog::StartSeqNo>(1);
    header.EndSeqNo = row.GetValueOrDefault<Schema::TxEventLog::EndSeqNo>(1);
    header.StartBytes = row.GetValueOrDefault<Schema::TxEventLog::StartBytes>(0);
    header.EndBytes = row.GetValueOrDefault<Schema::TxEventLog::EndBytes>(0);
    header.Generation = row.GetValueOrDefault<Schema::TxEventLog::Generation>(0);
    header.Overflowed = row.GetValueOrDefault<Schema::TxEventLog::Overflowed>(false);
    header.ResyncRequired = row.GetValueOrDefault<Schema::TxEventLog::ResyncRequired>(false);
    return {true, TTxEventLog(header)};
}

TLoadConfirmedBytesResult TTxEventLogRepository::LoadConfirmedBytes(
    NIceDb::TNiceDb& db,
    ui64 confirmedSeqNo) const
{
    auto row = db.Table<Schema::TxEventLog>().Key(confirmedSeqNo).Select<Schema::TxEventLog::EndBytes>();
    if (!row.IsReady()) {
        return {};
    }
    return {true, row.IsValid() ? row.GetValueOrDefault<Schema::TxEventLog::EndBytes>(0) : 0};
}

TReadEventBatchResult TTxEventLogRepository::ReadEventBatch(
    NIceDb::TNiceDb& db,
    ui64 fromSeqNo,
    ui64 maxBatchSize,
    ui64 maxBatchBytes) const
{
    const ui64 effectiveFrom = std::max<ui64>(1, fromSeqNo);
    const ui64 itemLimit = std::max<ui64>(1, maxBatchSize);

    auto range = db.Table<Schema::TxEventLog>().GreaterOrEqual(effectiveFrom);
    if (!range.Precharge(itemLimit, maxBatchBytes)) {
        return {false, {}};
    }

    auto rowset = range.Select();
    if (!rowset.IsReady()) {
        return {false, {}};
    }

    TVector<NKikimrScheme::TTxEvent> events;
    ui64 batchBytes = 0;
    while (!rowset.EndOfSet() && events.size() < itemLimit) {
        const ui64 seqNo = rowset.GetValue<Schema::TxEventLog::SeqNo>();
        const TString record = rowset.GetValue<Schema::TxEventLog::Record>();
        batchBytes += record.size();
        if (!events.empty() && batchBytes > maxBatchBytes) {
            break;
        }
        NKikimrScheme::TTxEvent event;
        Y_ENSURE(event.ParseFromString(record));
        event.SetSeqNo(seqNo);
        events.push_back(std::move(event));

        if (events.size() < itemLimit && !rowset.Next()) {
            return {false, {}};
        }
    }

    return {true, std::move(events)};
}

void TTxEventLogRepository::SaveLogChanges(NIceDb::TNiceDb& db, TTxEventLog& log) const {
    const auto changes = log.TakeChanges();
    for (const auto& [event, endBytes] : changes.InsertedEvents) {
        db.Table<Schema::TxEventLog>().Key(event.GetSeqNo()).Update(
            NIceDb::TUpdate<Schema::TxEventLog::Record>(event.SerializeAsString()),
            NIceDb::TUpdate<Schema::TxEventLog::EndBytes>(endBytes));
    }

    if (changes.DeleteFromSeqNo > 0) {
        for (ui64 seqNo = changes.DeleteFromSeqNo; seqNo <= changes.DeleteToSeqNo; ++seqNo) {
            db.Table<Schema::TxEventLog>().Key(seqNo).Delete();
        }
    }

    if (const auto& header = changes.Header) {
        db.Table<Schema::TxEventLog>().Key(HeaderRowKey).Update(
            NIceDb::TUpdate<Schema::TxEventLog::FirstStoredSeqNo>(header->FirstStoredSeqNo),
            NIceDb::TUpdate<Schema::TxEventLog::StartSeqNo>(header->StartSeqNo),
            NIceDb::TUpdate<Schema::TxEventLog::EndSeqNo>(header->EndSeqNo),
            NIceDb::TUpdate<Schema::TxEventLog::StartBytes>(header->StartBytes),
            NIceDb::TUpdate<Schema::TxEventLog::EndBytes>(header->EndBytes),
            NIceDb::TUpdate<Schema::TxEventLog::Generation>(header->Generation),
            NIceDb::TUpdate<Schema::TxEventLog::Overflowed>(header->Overflowed),
            NIceDb::TUpdate<Schema::TxEventLog::ResyncRequired>(header->ResyncRequired));
    }
}

}
