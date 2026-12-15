#pragma once

#include "allocated_tx_ids.h"

#include <ydb/core/base/row_version.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/common/worker_id.h>

#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/set.h>
#include <util/generic/vector.h>

#include <optional>
#include <utility>

namespace NKikimr::NReplication::NController {

using TWriteTxRequester = std::tuple<ui32, ui64, TWorkerId>; // service node, request cookie, exact worker
using TPendingWriteVersions = TMap<TRowVersion, THashSet<TWriteTxRequester>>;
using TIndexBuilds = TMap<std::pair<ui64, ui64>, NKikimrReplication::TIndexBuildState>;

struct TGlobalWriteTxsConfig {
    ui64 MaxOpenWriteTxs = 0;
};

struct TAssignedWriteTx {
    ui64 WriteTxId = 0;
    TRowVersion Version;
};

struct TWriteTxRange {
    TRowVersion From;
    TRowVersion To;
};

struct TWriteTxRangeLess {
    using is_transparent = void;

    bool operator()(const TWriteTxRange& lhs, const TWriteTxRange& rhs) const {
        return lhs.To < rhs.To;
    }

    bool operator()(const TWriteTxRange& range, const TRowVersion& version) const {
        return range.To < version;
    }

    bool operator()(const TRowVersion& version, const TWriteTxRange& range) const {
        return version < range.From;
    }
};

using TAssignedTxIds = TMap<TWriteTxRange, ui64, TWriteTxRangeLess>;

enum class EWriteTxAssignStop {
    None,
    TooManyOpenTxIds,
    TxIdsExhausted,
};

struct TWriteTxAssignment {
    TVector<ui64> PendingWriteTxIds;
    EWriteTxAssignStop StopReason = EWriteTxAssignStop::None;
};

struct TGlobalWriteTxsDiff {
    TAssignedTxIds Inserted;
    TVector<TRowVersion> Deleted;
};

class TGlobalWriteTxs {
public:
    TGlobalWriteTxs(const TGlobalWriteTxsConfig& config, TAllocatedTxIds::TPtr allocatedTxIds);
    TGlobalWriteTxs(
        const TGlobalWriteTxsConfig& config,
        TAllocatedTxIds::TPtr allocatedTxIds,
        TAssignedTxIds assignedTxIds);

    bool CanReserveExactVersions(ui64 limit, const TPendingWriteVersions& pending,
        const TSet<TRowVersion>& requested = {}) const;
    bool StartExactIndexJoin(const TRowVersion& joinVersion, ui64 limit, const TPendingWriteVersions& pending);
    std::optional<TAssignedWriteTx> AssignExactWriteTx(const TRowVersion& end, ui64 committingWriteTxId);
    TWriteTxAssignment AssignTableWriteTxs(
        const TPendingWriteVersions& pendingVersions,
        const TIndexBuilds& indexBuilds,
        ui64 committingWriteTxId,
        const TRowVersion& alreadyCommittedVersion);
    std::optional<TAssignedWriteTx> AssignIndexWriteTx(
        const TRowVersion& version,
        const TRowVersion& joinVersion,
        ui64 committingWriteTxId);
    bool StartIndexJoin(const TRowVersion& joinVersion);

    std::optional<TAssignedWriteTx> GetWriteTxToCommit() const;
    std::optional<TAssignedWriteTx> FindWriteTx(ui64 writeTxId) const;
    void ConfirmWriteTxCommit(ui64 writeTxId);
    void DiscardAssignments();

    const TAssignedTxIds& GetAssignedTxIds() const;
    TGlobalWriteTxsDiff ExtractChanges();

private:
    std::optional<TAssignedWriteTx> FindWriteTxToReuse(ui64 committingWriteTxId) const;
    std::optional<TAssignedWriteTx> FindOrOpenTableWriteTx(
        const TRowVersion& version,
        bool matchLaterWriteTx);
    bool CoverOverflowVersions(
        const TRowVersion& lastOverflowVersion,
        const TIndexBuilds& indexBuilds,
        ui64 committingWriteTxId);
    std::optional<TAssignedWriteTx> OpenWriteTx(const TRowVersion& version);
    TAssignedWriteTx ExtendWriteTx(const TRowVersion& to, const TRowVersion& version);
    TAssignedWriteTx ExtendLastWriteTx(const TRowVersion& version);
    void InsertWriteTx(const TWriteTxRange& range, ui64 writeTxId);
    void EraseWriteTx(TAssignedTxIds::const_iterator it);

    TGlobalWriteTxsConfig Config;
    TAllocatedTxIds::TPtr AllocatedTxIds;
    TAssignedTxIds AssignedTxIds;
    TGlobalWriteTxsDiff Changes;
};

}
