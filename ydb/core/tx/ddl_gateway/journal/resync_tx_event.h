#pragma once

#include "ddl_object.h"

#include <util/datetime/base.h>
#include <util/generic/vector.h>

namespace NKikimr::NDdlGateway {

TVector<NKikimrScheme::TTxEvent> MakeResyncTxEvents(
    TDdlObject object,
    const NKikimrScheme::TTxEventPath& database,
    TInstant now);

}
