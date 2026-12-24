#pragma once

#include "call_result.h"

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/library/actors/async/async.h>

namespace NKikimr::NReplication::NSchemeEvents {

class ISchemeShardClient {
public:
    using TReadTxEventsResult = TCallResult<NKikimrScheme::TEvTxEventsBatch>;

    virtual ~ISchemeShardClient() = default;

    virtual NActors::async<TReadTxEventsResult> ReadTxEvents(ui64 confirmedSeqNo, ui64 maxBatchSize) const = 0;
};

class TSchemeShardClient final : public ISchemeShardClient {
public:
    TSchemeShardClient(ui64 tabletId, const TString& database);

    NActors::async<TReadTxEventsResult> ReadTxEvents(ui64 confirmedSeqNo, ui64 maxBatchSize) const override;

private:
    const ui64 TabletId;
    const TString Database;
};

}
