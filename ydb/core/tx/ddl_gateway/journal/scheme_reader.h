#pragma once

#include "ddl_object.h"

#include <ydb/core/tx/replication/scheme_events/clients/call_result.h>
#include <ydb/library/actors/async/async.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <optional>

namespace NKikimr::NDdlGateway {

using TReadObjectResult = NReplication::NSchemeEvents::TCallResult<std::optional<TDdlObject>>;
using TChildren = TVector<NKikimrSchemeOp::TDirEntry>;
using TReadChildrenResult = NReplication::NSchemeEvents::TCallResult<std::optional<TChildren>>;

NKikimrSchemeOp::TDescribePath MakeDescribeRequest(const TString& path);

template <typename TResult>
TString GetErrorMessage(const TResult& result) {
    const auto* error = std::get_if<NReplication::NSchemeEvents::TError>(&result);
    return error ? error->Message : TString();
}

NActors::async<TReadObjectResult> ReadDdlObject(ui64 schemeShardId, NKikimrSchemeOp::TDescribePath request);
NActors::async<TReadChildrenResult> ReadChildren(ui64 schemeShardId, TString path);

}
