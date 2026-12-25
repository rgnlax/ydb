#include "request_repository.h"

#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tx/schemeshard/schemeshard_schema.h>

#include <util/generic/yexception.h>

namespace NKikimr::NSchemeShard {

TLoadTxEventRequestsResult TTxEventRequestRepository::LoadRequests(NIceDb::TNiceDb& db) const {
    auto rowset = db.Table<Schema::TxEventRequests>().Range().Select();
    if (!rowset.IsReady()) {
        return {};
    }

    TLoadTxEventRequestsResult result;
    while (!rowset.EndOfSet()) {
        const auto txId = rowset.GetValue<Schema::TxEventRequests::TxId>();
        auto& request = result.Requests[txId].emplace_back();
        Y_ENSURE(request.ParseFromString(rowset.GetValue<Schema::TxEventRequests::Request>()));
        if (!rowset.Next()) {
            return {};
        }
    }
    result.Ready = true;
    return result;
}

void TTxEventRequestRepository::InsertRequest(
    NIceDb::TNiceDb& db,
    TTxId txId,
    const NKikimrScheme::TTxEventRequest& request) const
{
    db.Table<Schema::TxEventRequests>().Key(txId, request.GetRequestIndex()).Update(
        NIceDb::TUpdate<Schema::TxEventRequests::Request>(request.SerializeAsString()));
}

void TTxEventRequestRepository::DeleteRequests(
    NIceDb::TNiceDb& db,
    TTxId txId,
    const TVector<NKikimrScheme::TTxEventRequest>& requests) const
{
    for (const auto& request : requests) {
        db.Table<Schema::TxEventRequests>().Key(txId, request.GetRequestIndex()).Delete();
    }
}

}
