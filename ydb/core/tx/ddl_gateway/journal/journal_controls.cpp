#include "journal_controls.h"

namespace NKikimr::NDdlGateway {

TJournalControls::TJournalControls()
    : MaxEntries(100000, 1, 1000000)
    , MaxBytes(512ll << 20, 1, 1ll << 40)
    , MaxBatchSize(1000, 1, 10000)
    , MaxBatchBytes(16 << 20, 1, 128 << 20)
    , MaxEventBytes(32 << 20, 1, 128 << 20)
{
}

void TJournalControls::Register(TControlBoard& controlBoard) {
    auto& controls = controlBoard.DdlGatewayControls;
    TControlBoard::RegisterSharedControl(MaxEntries, controls.JournalMaxEntries);
    TControlBoard::RegisterSharedControl(MaxBytes, controls.JournalMaxBytes);
    TControlBoard::RegisterSharedControl(MaxBatchSize, controls.JournalMaxBatchSize);
    TControlBoard::RegisterSharedControl(MaxBatchBytes, controls.JournalMaxBatchBytes);
    TControlBoard::RegisterSharedControl(MaxEventBytes, controls.JournalMaxEventBytes);
}

NSchemeShard::TTxEventLogSettings TJournalControls::GetSettings() const {
    NSchemeShard::TTxEventLogSettings settings;
    settings.MaxEntries = static_cast<ui64>(static_cast<i64>(MaxEntries));
    settings.MaxBytes = static_cast<ui64>(static_cast<i64>(MaxBytes));
    settings.MaxBatchSize = static_cast<ui64>(static_cast<i64>(MaxBatchSize));
    settings.MaxBatchBytes = static_cast<ui64>(static_cast<i64>(MaxBatchBytes));
    settings.MaxEventBytes = static_cast<ui64>(static_cast<i64>(MaxEventBytes));
    return settings;
}

}
