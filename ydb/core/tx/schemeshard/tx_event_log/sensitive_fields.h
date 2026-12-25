#pragma once

#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NKikimrSchemeOp {
    class TModifyScheme;
    class TPathDescription;
}

namespace NKikimr::NSchemeShard {

TVector<TString> ClearTxEventSecrets(NKikimrSchemeOp::TModifyScheme& modifyScheme);
TVector<TString> ClearTxEventSecrets(NKikimrSchemeOp::TPathDescription& description);

}
