#pragma once

#include "ddl_object.h"

#include <ydb/core/tx/replication/scheme_events/clients/call_result.h>
#include <ydb/library/actors/async/async.h>

#include <util/generic/string.h>

#include <optional>

namespace NKikimr::NDdlGateway {

using TReadObjectResult = NReplication::NSchemeEvents::TCallResult<std::optional<TDdlObject>>;
using TReadChildrenResult = NReplication::NSchemeEvents::TCallResult<TVector<NKikimrSchemeOp::TDirEntry>>;

NKikimrSchemeOp::TDescribePath MakeDescribeRequest(const TString& path);
TString GetErrorMessage(const TReadObjectResult& result);

NActors::async<TReadObjectResult> ReadDdlObject(ui64 schemeShardId, NKikimrSchemeOp::TDescribePath request);
NActors::async<TReadChildrenResult> ReadChildren(ui64 schemeShardId, TString path);

}
