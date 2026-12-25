#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/ddl_gateway/protos/ddl_gateway.pb.h>
#include <ydb/core/tx/ddl_gateway/protos/ddl_journal.pb.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NKikimr::NDdlGateway {

ui64 GetDdlTxId(const NKikimrDdlGateway::TEvForwardDdl& request);

struct TDdlLocation {
    TVector<TString> Directories;
    TVector<TString> Objects;
};

TDdlLocation FindDdlLocation(const NKikimrDdlGateway::TEvForwardDdl& request);

NKikimrDdlGateway::TDdlIntent MakeDdlIntent(
    const NKikimrDdlGateway::TEvForwardDdl& request,
    const NKikimrScheme::TTxEventPath& database);

TVector<TString> GetExclusivePaths(const NKikimrDdlGateway::TDdlIntent& intent);

}
