#pragma once

#include <ydb/core/tx/schemeshard/schemeshard_identificators.h>
#include <ydb/core/tx/schemeshard/schemeshard_path.h>
#include <ydb/core/tx/schemeshard/schemeshard_info_types.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>

namespace NKikimr {

struct TPathId;

namespace NSchemeShard {

class TSchemeShard;
struct TOperationContext;
struct TTxState;

} // namespace NSchemeShard

} // namespace NKikimr

namespace NKikimrTxDataShard {

class TCreateCdcStreamNotice;
class TChangefeedBarrier;

} // namespace NKikimrTxDataShard

namespace NKikimrSchemeObjectEvents {
class TChangefeedSubscribers;
}

namespace NKikimr::NSchemeShard::NCdcStreamAtTable {

TPathId GetReplicationOwner(const NKikimrSchemeOp::TModifyScheme& tx);
void SetReplicationOwner(NKikimrSchemeOp::TModifyScheme& tx, const TPathId& owner);

void FillChangefeedBarrier(const TPathId& table, TOperationContext& context, TConstArrayRef<TPathId> changed,
    NKikimrTxDataShard::TChangefeedBarrier& barrier);

void FillChangefeedSubscribers(const TPathId& table, TOperationContext& context,
    NKikimrSchemeObjectEvents::TChangefeedSubscribers& subscribers);

void FillNotice(const TPathId& pathId, TOperationContext& context, NKikimrTxDataShard::TCreateCdcStreamNotice& notice);

bool IsIndexTypeSupportedForCdc(NKikimrSchemeOp::EIndexType type);

bool HasCdcStreamOnImplTables(const TPath& indexPath);
bool SupportsIndexReplacement(TSchemeShard& ss, const TPath& indexPath);
bool CanMoveIndexStreams(TSchemeShard& ss, const TPath& indexPath);
void RecordIndexRetirement(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& successor, TStepId step);
void ForgetIndexRetirement(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& stream);

// A stream on an index impl table not accompanied by an index alter must still respect the base table lock.
bool CheckIndexBaseLock(const NKikimrSchemeOp::TModifyScheme& tx, const TPath& workingDirPath,
    TOperationContext& context, TString& errStr);

// Only for the Ready -> Ready index metadata update accompanying a CDC operation.
void MaybeGuardIndexWithBaseCdcScanLock(
    NKikimrSchemeOp::TModifyScheme& tx,
    const TPath& indexPath,
    TOperationContext& context);

void CheckWorkingDirOnPropose(const TPath::TChecker& checks, bool isTableIndex);
void CheckSrcDirOnPropose(
    const TPath::TChecker& checks,
    const TPath& path,
    TTxId op = InvalidTxId,
    bool internal = false,
    TPathId owner = {});

} // namespace NKikimr::NSchemeShard::NCdcStreamAtTable
