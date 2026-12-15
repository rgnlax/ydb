#include "cdc_schema_change.h"

#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/library/aclib/user_context.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NDataShard {

void PersistCdcSchemaChange(TDataShard& dataShard, NTabletFlatExecutor::TTransactionContext& txc,
    TOperation::TPtr op, const TPathId& tableId, const TUserTable& table,
    const NKikimrTxDataShard::TChangefeedBarrier* barrier, TTableSchemaChange changeKind)
{
    if (table.GetSchemaChangesCdcStreams().empty()) {
        return;
    }

    NKikimrChangeExchange::TSchemaChange change;
    if (changeKind.ColumnConstraintsChanged) {
        change.SetColumnConstraintsChanged(true);
    }
    if (changeKind.Truncate) {
        change.SetTruncate(true);
    }
    if (changeKind.PreviousPrimaryKeySize) {
        change.SetPreviousPrimaryKeySize(changeKind.PreviousPrimaryKeySize);
    }
    if (changeKind.ReplacedIndex) {
        change.SetReplacedIndex(TString(changeKind.ReplacedIndex));
    }
    if (barrier) {
        if (!barrier->StreamIdsSize() || !barrier->ChangefeedIdsSize()) {
            return;
        }
        change.MutableChangefeedIds()->CopyFrom(barrier->GetChangefeedIds());
        Sort(*change.MutableChangefeedIds());
    }
    const auto body = change.SerializeAsString();
    NIceDb::TNiceDb db(txc.DB);
    for (const auto& streamPathId : table.GetSchemaChangesCdcStreams()) {
        if (barrier && !IsIn(barrier->GetStreamIds(), streamPathId.LocalPathId)) {
            continue;
        }
        auto recordPtr = TChangeRecordBuilder(TChangeRecord::EKind::CdcSchemaChange)
            .WithOrder(dataShard.AllocateChangeRecordOrder(db))
            .WithGroup(0)
            .WithStep(op->GetStep())
            .WithTxId(op->GetTxId())
            .WithPathId(streamPathId)
            .WithTableId(tableId)
            .WithSchemaVersion(table.GetTableSchemaVersion())
            .WithBody(body)
            .WithUserCtx(NACLib::TUserContextBuilder().WithUserSID(BUILTIN_ACL_CDC_WITHOUT_USER_SID).Build())
            .Build();

        const auto& record = *recordPtr;
        dataShard.PersistChangeRecord(db, record);
        op->ChangeRecords().push_back(IDataShardChangeCollector::TChange{
            .Order = record.GetOrder(),
            .Group = record.GetGroup(),
            .Step = record.GetStep(),
            .TxId = record.GetTxId(),
            .PathId = record.GetPathId(),
            .BodySize = record.GetBodySize(),
            .TableId = record.GetTableId(),
            .SchemaVersion = record.GetSchemaVersion(),
        });
    }
}

}
