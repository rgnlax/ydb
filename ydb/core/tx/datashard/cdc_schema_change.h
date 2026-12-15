#pragma once

#include "datashard_impl.h"

namespace NKikimr::NDataShard {

struct TTableSchemaChange {
    bool ColumnConstraintsChanged = false;
    bool Truncate = false;
    ui32 PreviousPrimaryKeySize = 0;
    TStringBuf ReplacedIndex = {};
};

// Persist one complete schema event per schema-enabled CDC stream in the current transaction.
void PersistCdcSchemaChange(TDataShard& dataShard, NTabletFlatExecutor::TTransactionContext& txc,
    TOperation::TPtr op, const TPathId& tableId, const TUserTable& table,
    const NKikimrTxDataShard::TChangefeedBarrier* barrier = nullptr, TTableSchemaChange changeKind = {});

}
