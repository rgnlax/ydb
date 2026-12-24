#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/ddl_gateway/protos/ddl_journal.pb.h>

#include <util/generic/vector.h>

namespace NKikimr::NDdlGateway {

using TResyncList = TVector<NKikimrScheme::TTxEventPath>;

TResyncList MakeResyncList(
    const TVector<NKikimrScheme::TTxEventObject>& listedObjects,
    const TVector<NKikimrScheme::TTxEventObject>& recordedChanges,
    const TVector<NKikimrDdlGateway::TDdlIntent>& runningDdls);

}
