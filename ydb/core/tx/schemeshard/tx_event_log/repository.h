#pragma once

#include "model.h"

#include <util/generic/vector.h>

namespace NKikimr::NIceDb {
    class TNiceDb;
}

namespace NKikimr::NSchemeShard {

struct TLoadEventLogResult {
    bool Ready = false;
    TTxEventLog Log;
};

struct TLoadConfirmedBytesResult {
    bool Ready = false;
    ui64 ConfirmedBytes = 0;
};

struct TReadEventBatchResult {
    bool Ready = false;
    TVector<NKikimrScheme::TTxEvent> Events;
};

class TTxEventLogRepository {
public:
    static constexpr ui64 HeaderRowKey = 0;

    TLoadEventLogResult LoadEventLogHeader(NIceDb::TNiceDb& db) const;
    TLoadConfirmedBytesResult LoadConfirmedBytes(NIceDb::TNiceDb& db, ui64 confirmedSeqNo) const;
    TReadEventBatchResult ReadEventBatch(
        NIceDb::TNiceDb& db,
        ui64 fromSeqNo,
        ui64 maxBatchSize,
        ui64 maxBatchBytes) const;
    void SaveLogChanges(NIceDb::TNiceDb& db, TTxEventLog& log) const;
};

}
