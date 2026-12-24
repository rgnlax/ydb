#include "ddl_queue.h"

#include <util/generic/algorithm.h>
#include <util/generic/yexception.h>

namespace NKikimr::NDdlGateway {

bool TDdlQueue::Enqueue(ui64 txId, TVector<TString> paths) {
    SortUnique(paths);
    for (const auto& path : paths) {
        PathToTxIds[path].push_back(txId);
    }
    const auto [_, inserted] = TxIdToPaths.emplace(txId, std::move(paths));
    Y_ENSURE(inserted, "DDL " << txId << " is already queued");
    return IsReady(txId);
}

TVector<ui64> TDdlQueue::Release(ui64 txId) {
    Y_ENSURE(Contains(txId), "DDL " << txId << " is not queued");
    Y_ENSURE(IsReady(txId), "DDL " << txId << " is still waiting");
    return Cancel(txId);
}

TVector<ui64> TDdlQueue::Cancel(ui64 txId) {
    const auto cancelled = TxIdToPaths.find(txId);
    Y_ENSURE(cancelled != TxIdToPaths.end(), "DDL " << txId << " is not queued");

    TVector<ui64> nextTxIds;
    for (const auto& path : cancelled->second) {
        const auto queue = PathToTxIds.find(path);
        const bool wasFirst = queue->second.front() == txId;
        queue->second.erase(Find(queue->second.begin(), queue->second.end(), txId));
        if (queue->second.empty()) {
            PathToTxIds.erase(queue);
        } else if (wasFirst) {
            nextTxIds.push_back(queue->second.front());
        }
    }
    TxIdToPaths.erase(cancelled);

    SortUnique(nextTxIds);
    EraseIf(nextTxIds, [this](ui64 nextTxId) {
        return !IsReady(nextTxId);
    });
    return nextTxIds;
}

bool TDdlQueue::Contains(ui64 txId) const {
    return TxIdToPaths.contains(txId);
}

bool TDdlQueue::IsReady(ui64 txId) const {
    return AllOf(TxIdToPaths.at(txId), [&](const TString& path) {
        return PathToTxIds.at(path).front() == txId;
    });
}

}
