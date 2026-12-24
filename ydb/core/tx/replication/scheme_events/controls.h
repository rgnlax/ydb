#pragma once

#include <ydb/core/control/lib/immediate_control_board_impl.h>

#include <util/datetime/base.h>

namespace NKikimr::NReplication::NSchemeEvents {

struct TSchemeEventSettings {
    bool Enabled = true;
    ui64 ReadBatchSize = 0;
    TDuration PublishTimeout;
    TDuration RetryInitialDelay;
    TDuration RetryMaxDelay;
};

class TSchemeEventControls {
public:
    TSchemeEventControls();

    void Register(TIntrusivePtr<TControlBoard>& icb);
    TSchemeEventSettings GetSettings() const;

private:
    TControlWrapper Enabled;
    TControlWrapper ReadBatchSize;
    TControlWrapper PublishTimeoutMs;
    TControlWrapper RetryInitialDelayMs;
    TControlWrapper RetryMaxDelayMs;
};

}
