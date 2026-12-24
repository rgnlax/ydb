#pragma once

#include "call_result.h"

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/library/actors/async/async.h>

namespace NKikimr::NReplication::NSchemeEvents {

class ISchemeShardClient {
public:
    using TReadTxEventsResult = TCallResult<NKikimrScheme::TEvTxEventsBatch>;
    using TStartResyncResult = TCallResult<NKikimrScheme::TEvTxEventResyncStarted>;
    using TReadResyncTxEventsResult = TCallResult<NKikimrScheme::TEvResyncTxEventsBatch>;

    virtual ~ISchemeShardClient() = default;

    virtual NActors::async<TReadTxEventsResult> ReadTxEvents(
        ui64 confirmedSeqNo,
        ui64 maxBatchSize,
        bool resyncCompleted) const = 0;
    virtual NActors::async<TStartResyncResult> StartResync(ui64 minSeqNo) const = 0;
    virtual NActors::async<TReadResyncTxEventsResult> ReadResyncTxEvents(ui64 resyncSeqNo, ui64 fromIndex) const = 0;
};

class TSchemeShardClient final : public ISchemeShardClient {
public:
    TSchemeShardClient(ui64 tabletId, const TString& database);

    NActors::async<TReadTxEventsResult> ReadTxEvents(
        ui64 confirmedSeqNo,
        ui64 maxBatchSize,
        bool resyncCompleted) const override;
    NActors::async<TStartResyncResult> StartResync(ui64 minSeqNo) const override;
    NActors::async<TReadResyncTxEventsResult> ReadResyncTxEvents(ui64 resyncSeqNo, ui64 fromIndex) const override;

private:
    const ui64 TabletId;
    const TString Database;
};

}
