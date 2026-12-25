#pragma once

#include <util/generic/deque.h>
#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/types.h>

namespace NKikimr::NDdlGateway {

class TDdlQueue {
public:
    bool Enqueue(ui64 txId, TVector<TString> paths);
    TVector<ui64> Release(ui64 txId);
    TVector<ui64> Cancel(ui64 txId);
    bool Contains(ui64 txId) const;

private:
    bool IsReady(ui64 txId) const;

    THashMap<TString, TDeque<ui64>> PathToTxIds;
    THashMap<ui64, TVector<TString>> TxIdToPaths;
};

}
