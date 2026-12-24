#pragma once

#include <ydb/core/scheme/scheme_pathid.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NKikimrSchemeOp {
    class TDescribePath;
    class TPathDescription;
}

namespace NKikimr::NSchemeShard {

NKikimrSchemeOp::TDescribePath MakeTxEventDescribeRequest(const TPathId& pathId);
TVector<TString> ClearTxEventDescription(NKikimrSchemeOp::TPathDescription& description);

}
