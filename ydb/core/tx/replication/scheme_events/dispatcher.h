#pragma once

#include "handler.h"

namespace NKikimr::NReplication::NSchemeEvents {

THandleResult HandleTxEvent(const NKikimrScheme::TTxEvent& txEvent);

}
