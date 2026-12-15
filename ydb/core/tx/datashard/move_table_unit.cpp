#include "datashard_cdc_stream_common.h"
#include "datashard_impl.h"
#include "datashard_pipeline.h"
#include "execution_unit_ctors.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

class TMoveTableUnit : public TCdcStreamUnitBase {
public:
    TMoveTableUnit(TDataShard& dataShard, TPipeline& pipeline)
        : TCdcStreamUnitBase(EExecutionUnitKind::MoveTable, false, dataShard, pipeline)
    { }

    bool IsReadyToExecute(TOperation::TPtr) const override {
        return true;
    }

    void MoveChangeRecords(NIceDb::TNiceDb& db, const NKikimrTxDataShard::TMoveTable& move, TVector<IDataShardChangeCollector::TChange>& changeRecords) {
        const THashMap<TPathId, TPathId> remap = DataShard.GetRemapIndexes(move);

        for (auto& record: changeRecords) {
            // We skip records for deleted indexes
            if (remap.contains(record.PathId)) {
                record.PathId = remap.at(record.PathId);
                if (record.LockId) {
                    DataShard.MoveChangeRecord(db, record.LockId, record.LockOffset, record.PathId);
                } else {
                    DataShard.MoveChangeRecord(db, record.Order, record.PathId);
                }
            }
        }

        for (auto& pr : DataShard.GetLockChangeRecords()) {
            for (auto& record : pr.second.Changes) {
                if (remap.contains(record.PathId)) {
                    record.PathId = remap.at(record.PathId);
                    DataShard.MoveChangeRecord(db, record.LockId, record.LockOffset, record.PathId);
                }
            }
        }
    }

    bool ReloadChanges(NIceDb::TNiceDb& db, TVector<IDataShardChangeCollector::TChange>& records) {
        auto changesQueue = DataShard.TakeChangesQueue();
        auto lockChangeRecords = DataShard.TakeLockChangeRecords();
        auto committedLockChangeRecords = DataShard.TakeCommittedLockChangeRecords();

        if (DataShard.LoadChangeRecords(db, records) && DataShard.LoadLockChangeRecords(db)
            && DataShard.LoadChangeRecordCommits(db, records))
        {
            return true;
        }

        DataShard.SetChangesQueue(std::move(changesQueue));
        DataShard.SetLockChangeRecords(std::move(lockChangeRecords));
        DataShard.SetCommittedLockChangeRecords(std::move(committedLockChangeRecords));
        return false;
    }

    EExecutionStatus Execute(TOperation::TPtr op, TTransactionContext& txc, const TActorContext& ctx) override {
        Y_ENSURE(op->IsSchemeTx());

        TActiveTransaction* tx = dynamic_cast<TActiveTransaction*>(op.Get());
        Y_ENSURE(tx, "cannot cast operation of kind " << op->GetKind());

        if (tx->GetSchemeTxType() != TSchemaOperation::ETypeMoveTable) {
            return EExecutionStatus::Executed;
        }

        const auto& schemeTx = tx->GetSchemeTx();
        if (!schemeTx.HasMoveTable()) {
            return EExecutionStatus::Executed;
        }

        NIceDb::TNiceDb db(txc.DB);

        op->ChangeRecords().clear();

        const auto& params = schemeTx.GetMoveTable();
        const auto srcId = TPathId::FromProto(params.GetPathId());
        const bool restartSender = !params.DropCdcStreamPathIdSize()
            || DataShard.GetUserTables().at(srcId.LocalPathId)->HasAsyncIndexes();
        if (restartSender && !ReloadChanges(db, op->ChangeRecords())) {
            return EExecutionStatus::Restart;
        }

        YDB_LOG_DEBUG("TMoveTableUnit Execute changeRecords",
            {"schemeTx", schemeTx.DebugString()},
            {"size", op->ChangeRecords().size()},
            {"tabletId", DataShard.TabletID()});

        if (restartSender) {
            DataShard.SuspendChangeSender(ctx);
        }
        const auto table = DataShard.MoveUserTable(op, params, ctx, txc);
        for (const auto& id : params.GetDropCdcStreamPathId()) {
            DropCdcStream(txc, srcId, TPathId::FromProto(id), *table);
        }
        if (restartSender) {
            MoveChangeRecords(db, params, op->ChangeRecords());
        }

        BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE);
        op->Result()->SetStepOrderId(op->GetStepOrder().ToPair());

        return EExecutionStatus::DelayCompleteNoMoreRestarts;
    }

    void Complete(TOperation::TPtr op, const TActorContext& ctx) override {
        TCdcStreamUnitBase::Complete(op, ctx);
        RemoveSenders.clear();
        if (DataShard.GetChangeSender()) {
            return;
        }
        DataShard.CreateChangeSender(ctx);
        DataShard.MaybeActivateChangeSender(ctx);
        DataShard.EnqueueChangeRecords(std::move(op->ChangeRecords()), 0, true);
    }
};

THolder<TExecutionUnit> CreateMoveTableUnit(TDataShard& dataShard, TPipeline& pipeline) {
    return THolder(new TMoveTableUnit(dataShard, pipeline));
}

} // namespace NDataShard
} // namespace NKikimr


#undef YDB_LOG_THIS_FILE_COMPONENT

