#pragma once

#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/tx/schemeshard/tx_event_log/model.h>

namespace NKikimr::NDdlGateway {

class TJournalControls {
public:
    TJournalControls();

    void Register(TControlBoard& controlBoard);
    NSchemeShard::TTxEventLogSettings GetSettings() const;

private:
    TControlWrapper MaxEntries;
    TControlWrapper MaxBytes;
    TControlWrapper MaxBatchSize;
    TControlWrapper MaxBatchBytes;
    TControlWrapper MaxEventBytes;
};

}
