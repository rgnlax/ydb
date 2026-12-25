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

template <typename TReplyEvent, typename TRecord>
NActors::async<TCallResult<TRecord>> CallForRecord(ui64 tabletId, THolder<NActors::IEventBase> request) {
    auto result = co_await CallTablet<TReplyEvent>(tabletId, std::move(request));
    if (const auto* timeout = std::get_if<TTimeout>(&result)) {
        co_return *timeout;
    }
    if (const auto* error = std::get_if<TError>(&result)) {
        co_return *error;
    }
    co_return std::get<typename TReplyEvent::TPtr>(result)->Get()->Record;
}

}

TSchemeShardClient::TSchemeShardClient(ui64 tabletId, const TString& database)
    : TabletId(tabletId)
    , Database(database)
{
}

NActors::async<ISchemeShardClient::TReadTxEventsResult> TSchemeShardClient::ReadTxEvents(
    ui64 confirmedSeqNo,
    ui64 maxBatchSize,
    bool resyncCompleted) const
{
    auto request = MakeHolder<TEvSchemeShard::TEvReadTxEvents>(
        GetNextSeqNo(confirmedSeqNo), confirmedSeqNo, maxBatchSize);
    request->Record.SetDatabase(Database);
    request->Record.SetResyncCompleted(resyncCompleted);
    co_return co_await CallForRecord<TEvSchemeShard::TEvTxEventsBatch, NKikimrScheme::TEvTxEventsBatch>(
        TabletId, std::move(request));
}

NActors::async<ISchemeShardClient::TStartResyncResult> TSchemeShardClient::StartResync(ui64 minSeqNo) const {
    auto request = MakeHolder<TEvSchemeShard::TEvStartTxEventResync>();
    request->Record.SetDatabase(Database);
    request->Record.SetMinSeqNo(minSeqNo);
    co_return co_await CallForRecord<
        TEvSchemeShard::TEvTxEventResyncStarted, NKikimrScheme::TEvTxEventResyncStarted>(TabletId, std::move(request));
}

NActors::async<ISchemeShardClient::TReadResyncTxEventsResult> TSchemeShardClient::ReadResyncTxEvents(
    ui64 resyncSeqNo,
    ui64 fromIndex) const
{
    auto request = MakeHolder<TEvSchemeShard::TEvReadResyncTxEvents>();
    request->Record.SetResyncSeqNo(resyncSeqNo);
    request->Record.SetFromIndex(fromIndex);
    request->Record.SetDatabase(Database);
    co_return co_await CallForRecord<
        TEvSchemeShard::TEvResyncTxEventsBatch, NKikimrScheme::TEvResyncTxEventsBatch>(TabletId, std::move(request));
}

}
