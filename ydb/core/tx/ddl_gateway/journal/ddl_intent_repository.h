#pragma once

#include <ydb/core/tx/ddl_gateway/protos/ddl_journal.pb.h>

#include <util/generic/hash.h>

namespace NKikimr::NIceDb {
    class TNiceDb;
}

namespace NKikimr::NDdlGateway {

struct TLoadDdlIntentsResult {
    bool Ready = false;
    THashMap<ui64, NKikimrDdlGateway::TDdlIntent> TxIdToIntent;
};

class TDdlIntentRepository {
public:
    TLoadDdlIntentsResult LoadDdlIntents(NIceDb::TNiceDb& db) const;
    void InsertDdlIntent(NIceDb::TNiceDb& db, ui64 txId, const NKikimrDdlGateway::TDdlIntent& intent) const;
    void DeleteDdlIntent(NIceDb::TNiceDb& db, ui64 txId) const;
};

}
