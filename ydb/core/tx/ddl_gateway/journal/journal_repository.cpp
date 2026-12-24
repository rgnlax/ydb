#include "journal_repository.h"
#include "schema.h"

#include <util/generic/yexception.h>

namespace NKikimr::NDdlGateway {

using Schema = TDdlGatewaySchema;

TLoadJournalsResult TJournalRepository::LoadJournals(NIceDb::TNiceDb& db) const {
    auto rowset = db.Table<Schema::Journals>().Range().Select();
    if (!rowset.IsReady()) {
        return {};
    }

    THashMap<ui64, TStoredJournal> schemeShardIdToJournal;
    while (!rowset.EndOfSet()) {
        NSchemeShard::TTxEventLogHeader header;
        header.FirstStoredSeqNo = rowset.GetValueOrDefault<Schema::Journals::FirstStoredSeqNo>(1);
        header.StartSeqNo = rowset.GetValueOrDefault<Schema::Journals::StartSeqNo>(1);
        header.EndSeqNo = rowset.GetValueOrDefault<Schema::Journals::EndSeqNo>(1);
        header.StartBytes = rowset.GetValueOrDefault<Schema::Journals::StartBytes>(0);
        header.EndBytes = rowset.GetValueOrDefault<Schema::Journals::EndBytes>(0);
        header.Overflowed = rowset.GetValueOrDefault<Schema::Journals::Overflowed>(false);
        header.ResyncRequired = rowset.GetValueOrDefault<Schema::Journals::ResyncRequired>(false);
        schemeShardIdToJournal.emplace(
            rowset.GetValue<Schema::Journals::SchemeShardId>(),
            TStoredJournal{
                rowset.GetValueOrDefault<Schema::Journals::Database>(TString()),
                NSchemeShard::TTxEventLog(header),
            });
        if (!rowset.Next()) {
            return {};
        }
    }
    return {true, std::move(schemeShardIdToJournal)};
}

void TJournalRepository::SaveDatabase(NIceDb::TNiceDb& db, ui64 schemeShardId, const TString& database) const {
    db.Table<Schema::Journals>().Key(schemeShardId).Update(
        NIceDb::TUpdate<Schema::Journals::Database>(database));
}

void TJournalRepository::DeleteJournal(NIceDb::TNiceDb& db, ui64 schemeShardId) const {
    db.Table<Schema::Journals>().Key(schemeShardId).Delete();
}

void TJournalRepository::SaveLogChanges(
    NIceDb::TNiceDb& db,
    ui64 schemeShardId,
    NSchemeShard::TTxEventLog& txEventLog) const
{
    const auto changes = txEventLog.TakeChanges();
    for (const auto& [event, endBytes] : changes.InsertedEvents) {
        db.Table<Schema::TxEvents>().Key(schemeShardId, event.GetSeqNo()).Update(
            NIceDb::TUpdate<Schema::TxEvents::Record>(event.SerializeAsString()),
            NIceDb::TUpdate<Schema::TxEvents::EndBytes>(endBytes));
    }
    if (changes.DeleteFromSeqNo > 0) {
        for (ui64 seqNo = changes.DeleteFromSeqNo; seqNo <= changes.DeleteToSeqNo; ++seqNo) {
            db.Table<Schema::TxEvents>().Key(schemeShardId, seqNo).Delete();
        }
    }
    if (const auto& header = changes.Header) {
        db.Table<Schema::Journals>().Key(schemeShardId).Update(
            NIceDb::TUpdate<Schema::Journals::FirstStoredSeqNo>(header->FirstStoredSeqNo),
            NIceDb::TUpdate<Schema::Journals::StartSeqNo>(header->StartSeqNo),
            NIceDb::TUpdate<Schema::Journals::EndSeqNo>(header->EndSeqNo),
            NIceDb::TUpdate<Schema::Journals::StartBytes>(header->StartBytes),
            NIceDb::TUpdate<Schema::Journals::EndBytes>(header->EndBytes),
            NIceDb::TUpdate<Schema::Journals::Overflowed>(header->Overflowed),
            NIceDb::TUpdate<Schema::Journals::ResyncRequired>(header->ResyncRequired));
    }
}

NSchemeShard::TLoadConfirmedBytesResult TJournalRepository::LoadConfirmedBytes(
    NIceDb::TNiceDb& db,
    ui64 schemeShardId,
    ui64 confirmedSeqNo) const
{
    auto row = db.Table<Schema::TxEvents>().Key(schemeShardId, confirmedSeqNo).Select<Schema::TxEvents::EndBytes>();
    if (!row.IsReady()) {
        return {};
    }
    return {true, row.IsValid() ? row.GetValueOrDefault<Schema::TxEvents::EndBytes>(0) : 0};
}

NSchemeShard::TReadEventBatchResult TJournalRepository::ReadEventBatch(
    NIceDb::TNiceDb& db,
    ui64 schemeShardId,
    ui64 fromSeqNo,
    ui64 maxBatchSize,
    ui64 maxBatchBytes) const
{
    auto range = db.Table<Schema::TxEvents>()
        .GreaterOrEqual(schemeShardId, fromSeqNo)
        .LessOrEqual(schemeShardId, Max<ui64>());
    if (!range.Precharge(maxBatchSize, maxBatchBytes)) {
        return {};
    }
    auto rowset = range.Select();
    if (!rowset.IsReady()) {
        return {};
    }

    TVector<NKikimrScheme::TTxEvent> events;
    ui64 batchBytes = 0;
    while (!rowset.EndOfSet() && events.size() < maxBatchSize) {
        const TString record = rowset.GetValue<Schema::TxEvents::Record>();
        batchBytes += record.size();
        if (!events.empty() && batchBytes > maxBatchBytes) {
            break;
        }
        auto& event = events.emplace_back();
        Y_ENSURE(event.ParseFromString(record));
        event.SetSeqNo(rowset.GetValue<Schema::TxEvents::SeqNo>());
        if (events.size() < maxBatchSize && !rowset.Next()) {
            return {};
        }
    }
    return {true, std::move(events)};
}

}
