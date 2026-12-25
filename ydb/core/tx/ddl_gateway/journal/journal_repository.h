#pragma once

#include <ydb/core/tx/schemeshard/tx_event_log/model.h>
#include <ydb/core/tx/schemeshard/tx_event_log/repository.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>

namespace NKikimr::NIceDb {
    class TNiceDb;
}

namespace NKikimr::NDdlGateway {

struct TStoredJournal {
    TString Database;
    NSchemeShard::TTxEventLog TxEventLog;
};

struct TLoadJournalsResult {
    bool Ready = false;
    THashMap<ui64, TStoredJournal> SchemeShardIdToJournal;
};

class TJournalRepository {
public:
    TLoadJournalsResult LoadJournals(NIceDb::TNiceDb& db) const;
    void SaveDatabase(NIceDb::TNiceDb& db, ui64 schemeShardId, const TString& database) const;
    void DeleteJournal(NIceDb::TNiceDb& db, ui64 schemeShardId) const;
    void SaveLogChanges(NIceDb::TNiceDb& db, ui64 schemeShardId, NSchemeShard::TTxEventLog& txEventLog) const;

    NSchemeShard::TLoadConfirmedBytesResult LoadConfirmedBytes(
        NIceDb::TNiceDb& db,
        ui64 schemeShardId,
        ui64 confirmedSeqNo) const;
    NSchemeShard::TReadEventBatchResult ReadEventBatch(
        NIceDb::TNiceDb& db,
        ui64 schemeShardId,
        ui64 fromSeqNo,
        ui64 maxBatchSize,
        ui64 maxBatchBytes) const;
};

}
