#include "scheme_reader.h"

#include <ydb/core/tx/replication/scheme_events/clients/tablet_call.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/tx_event_log/object_description.h>

namespace NKikimr::NDdlGateway {

using namespace NActors;
using namespace NSchemeShard;
using NReplication::NSchemeEvents::CallTablet;
using NReplication::NSchemeEvents::TError;

namespace {

using TDescribeReply = TEvSchemeShard::TEvDescribeSchemeResult::TPtr;

async<TDescribeReply> CallDescribeScheme(ui64 schemeShardId, NKikimrSchemeOp::TDescribePath request) {
    auto result = co_await CallTablet<TEvSchemeShard::TEvDescribeSchemeResult>(
        schemeShardId,
        MakeHolder<TEvSchemeShard::TEvDescribeScheme>(request));
    auto* reply = std::get_if<TDescribeReply>(&result);
    co_return reply ? std::move(*reply) : TDescribeReply();
}

async<TReadObjectResult> DescribeObject(ui64 schemeShardId, NKikimrSchemeOp::TDescribePath request) {
    const auto reply = co_await CallDescribeScheme(schemeShardId, std::move(request));
    if (!reply) {
        co_return TError{Ydb::StatusIds::UNAVAILABLE, "SchemeShard is unavailable"};
    }

    const auto& record = reply->Get()->GetRecord();
    switch (record.GetStatus()) {
        case NKikimrScheme::StatusSuccess:
            co_return std::optional<TDdlObject>(ParseDdlObject(record));
        case NKikimrScheme::StatusPathDoesNotExist:
            co_return std::optional<TDdlObject>();
        default:
            co_return TError{Ydb::StatusIds::UNAVAILABLE, record.GetReason()};
    }
}

}

NKikimrSchemeOp::TDescribePath MakeDescribeRequest(const TString& path) {
    auto request = MakeTxEventDescribeRequest(TPathId());
    request.ClearSchemeshardId();
    request.ClearPathId();
    request.SetPath(path);
    return request;
}

TString GetErrorMessage(const TReadObjectResult& result) {
    const auto* error = std::get_if<TError>(&result);
    return error ? error->Message : TString();
}

async<TReadObjectResult> ReadDdlObject(ui64 schemeShardId, NKikimrSchemeOp::TDescribePath request) {
    auto result = co_await DescribeObject(schemeShardId, std::move(request));
    auto* object = std::get_if<std::optional<TDdlObject>>(&result);
    if (!object || !*object || !(*object)->Object.HasSourcePath()) {
        co_return result;
    }

    auto sourceResult = co_await DescribeObject(
        schemeShardId, MakeDescribeRequest((*object)->Object.GetSourcePath()));
    const auto* source = std::get_if<std::optional<TDdlObject>>(&sourceResult);
    if (!source) {
        co_return sourceResult;
    }
    if (*source) {
        *(*object)->Object.MutableSourcePathId() = (*source)->Object.GetPathId();
    }
    co_return result;
}

async<TReadChildrenResult> ReadChildren(ui64 schemeShardId, TString path) {
    auto request = MakeDescribeRequest(path);
    request.MutableOptions()->SetReturnChildren(true);
    const auto reply = co_await CallDescribeScheme(schemeShardId, std::move(request));
    if (!reply) {
        co_return TError{Ydb::StatusIds::UNAVAILABLE, "SchemeShard is unavailable"};
    }

    const auto& record = reply->Get()->GetRecord();
    if (record.GetStatus() == NKikimrScheme::StatusPathDoesNotExist) {
        co_return std::optional<TChildren>();
    }
    if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
        co_return TError{Ydb::StatusIds::UNAVAILABLE, record.GetReason()};
    }
    const auto& children = record.GetPathDescription().GetChildren();
    co_return std::make_optional<TChildren>(children.begin(), children.end());
}

}
