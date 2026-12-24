#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard_identificators.h>

#include <util/generic/hash.h>
#include <util/generic/vector.h>

namespace NKikimr::NIceDb {
    class TNiceDb;
}

namespace NKikimr::NSchemeShard {

struct TLoadTxEventRequestsResult {
    bool Ready = false;
    THashMap<TTxId, TVector<NKikimrScheme::TTxEventRequest>> Requests;
};

class TTxEventRequestRepository {
public:
    TLoadTxEventRequestsResult LoadRequests(NIceDb::TNiceDb& db) const;
    void InsertRequest(
        NIceDb::TNiceDb& db,
        TTxId txId,
        const NKikimrScheme::TTxEventRequest& request) const;
    void DeleteRequests(
        NIceDb::TNiceDb& db,
        TTxId txId,
        const TVector<NKikimrScheme::TTxEventRequest>& requests) const;
};

}
