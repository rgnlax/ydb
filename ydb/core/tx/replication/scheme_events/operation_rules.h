#pragma once

#include "handler.h"

namespace NKikimr::NReplication::NSchemeEvents {

enum class EOperationRule {
    Publish,
    ReportNotSupported,
    Skip,
};

struct TOperationRule {
    ui32 OperationType = 0;
    EOperationRule Rule = EOperationRule::Skip;
    TTxEventHandler Handler = nullptr;
    const char* Reason = nullptr;
};

const TOperationRule* FindOperationRule(ui32 operationType);

}
