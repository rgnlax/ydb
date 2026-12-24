#include "schemeshard.h"
#include "tablet_call.h"

#include <ydb/core/tx/schemeshard/schemeshard.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;

constexpr ui64 FirstUnconfirmedSeqNo = 0;

ui64 GetNextSeqNo(ui64 confirmedSeqNo) {
    return confirmedSeqNo > 0 ? confirmedSeqNo + 1 : FirstUnconfirmedSeqNo;
}

}

TSchemeShardClient::TSchemeShardClient(ui64 tabletId, const TString& database)
    : TabletId(tabletId)
    , Database(database)
{
}

NActors::async<ISchemeShardClient::TReadTxEventsResult> TSchemeShardClient::ReadTxEvents(
    ui64 confirmedSeqNo,
    ui64 maxBatchSize) const
{
    auto request = MakeHolder<TEvSchemeShard::TEvReadTxEvents>(
        GetNextSeqNo(confirmedSeqNo), confirmedSeqNo, maxBatchSize);
    request->Record.SetDatabase(Database);
    auto result = co_await CallTablet<TEvSchemeShard::TEvTxEventsBatch>(TabletId, std::move(request));
    if (const auto* timeout = std::get_if<TTimeout>(&result)) {
        co_return *timeout;
    }
    if (const auto* error = std::get_if<TError>(&result)) {
        co_return *error;
    }
    co_return std::get<TEvSchemeShard::TEvTxEventsBatch::TPtr>(result)->Get()->Record;
}

}
