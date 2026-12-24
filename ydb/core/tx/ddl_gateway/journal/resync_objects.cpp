#include "ddl_journal_events.h"
#include "resync_objects.h"
#include "resync_tx_event.h"
#include "scheme_reader.h"

#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/tx_event_log/create_operation.h>
#include <ydb/core/tx/schemeshard/tx_event_log/object_description.h>
#include <ydb/core/util/backoff.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/deque.h>

#include <algorithm>
#include <iterator>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_PROXY

namespace NKikimr::NDdlGateway {

namespace {

using namespace NActors;
using namespace NSchemeShard;
using NKikimrScheme::TEvTxEventsBatch;
using NKikimrScheme::TTxEvent;

constexpr TDuration RetryInitialDelay = TDuration::MilliSeconds(50);
constexpr TDuration RetryMaxDelay = TDuration::Seconds(1);
constexpr size_t ReadAttempts = 5;
constexpr ui64 MaxBatchSize = 100;

bool HasListedChildren(NKikimrSchemeOp::EPathType pathType) {
    return pathType == NKikimrSchemeOp::EPathTypeDir || pathType == NKikimrSchemeOp::EPathTypeColumnStore;
}

bool DependsOnOtherObjects(NKikimrSchemeOp::EPathType pathType) {
    switch (pathType) {
        case NKikimrSchemeOp::EPathTypeExternalTable:
        case NKikimrSchemeOp::EPathTypeStreamingQuery:
        case NKikimrSchemeOp::EPathTypeTransfer:
        case NKikimrSchemeOp::EPathTypeView:
            return true;
        default:
            return false;
    }
}

NKikimrScheme::TTxEventPath MakeResyncObject(const TString& parentPath, const NKikimrSchemeOp::TDirEntry& child) {
    NKikimrScheme::TTxEventPath object;
    object.SetPath(parentPath + "/" + child.GetName());
    TPathId(child.GetSchemeshardId(), child.GetPathId()).ToProto(object.MutablePathId());
    return object;
}

class TResyncLister final : public TActorBootstrapped<TResyncLister> {
public:
    static constexpr char ActorName[] = "DDL_GATEWAY_RESYNC_LISTER";

    TResyncLister(const TActorId& gateway, ui64 schemeShardId, const TString& database)
        : Gateway(gateway)
        , SchemeShardId(schemeShardId)
        , PendingPaths({database})
    {
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
        Run();
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void Run() {
        const bool isListed = co_await ListObjects();
        Send(Gateway, new TEvDdlJournal::TEvResyncListed(
            SchemeShardId, isListed ? std::make_shared<const TResyncObjects>(std::move(Objects)) : nullptr));
        PassAway();
    }

    async<bool> ListObjects() {
        while (!PendingPaths.empty()) {
            const TString path = std::move(PendingPaths.front());
            PendingPaths.pop_front();
            const auto result = co_await ReadChildren(SchemeShardId, path);
            const auto* children = std::get_if<TVector<NKikimrSchemeOp::TDirEntry>>(&result);
            if (!children) {
                YDB_LOG_WARN("DdlGateway cannot list objects of a resync",
                    {"schemeShardId", SchemeShardId},
                    {"path", path});
                co_return false;
            }
            for (const auto& child : *children) {
                AddObject(path, child);
            }
        }
        std::move(DependentObjects.begin(), DependentObjects.end(), std::back_inserter(Objects));
        co_return true;
    }

    void AddObject(const TString& parentPath, const NKikimrSchemeOp::TDirEntry& child) {
        if (!child.GetCreateFinished() || !FindCreateOperation(child.GetPathType())) {
            return;
        }
        auto object = MakeResyncObject(parentPath, child);
        if (HasListedChildren(child.GetPathType())) {
            PendingPaths.push_back(object.GetPath());
        }
        auto& objects = DependsOnOtherObjects(child.GetPathType()) ? DependentObjects : Objects;
        objects.push_back(std::move(object));
    }

    const TActorId Gateway;
    const ui64 SchemeShardId;
    TDeque<TString> PendingPaths;
    TResyncObjects Objects;
    TResyncObjects DependentObjects;
};

class TResyncReader final : public TActorBootstrapped<TResyncReader> {
public:
    static constexpr char ActorName[] = "DDL_GATEWAY_RESYNC_READER";

    TResyncReader(
        ui64 schemeShardId,
        const NKikimrScheme::TTxEventPath& database,
        TResyncObjectsPtr objects,
        const TResyncBatchRequest& request)
        : SchemeShardId(schemeShardId)
        , Database(database)
        , Objects(std::move(objects))
        , Request(request)
    {
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
        Run();
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void Run() {
        const bool isRead = co_await ReadBatch();
        if (!isRead) {
            Batch.Clear();
        }
        Batch.SetStatus(isRead ? TEvTxEventsBatch::STATUS_OK : TEvTxEventsBatch::STATUS_OVERLOADED);

        auto response = MakeHolder<TEvSchemeShard::TEvResyncTxEventsBatch>();
        response->Record = std::move(Batch);
        Send(Request.Sender, response.Release(), 0, Request.Cookie);
        PassAway();
    }

    async<bool> ReadBatch() {
        const ui64 endIndex = Min<ui64>(Objects->size(), Request.FromIndex + MaxBatchSize);
        ui64 index = Request.FromIndex;
        for (ui64 batchBytes = 0; index < endIndex && batchBytes < Request.MaxBatchBytes; ++index) {
            const auto& path = Objects->at(index);
            auto result = co_await ReadObject(TPathId::FromProto(path.GetPathId()));
            auto* object = std::get_if<std::optional<TDdlObject>>(&result);
            if (!object) {
                co_return false;
            }
            if (!*object) {
                *Batch.AddVanished() = path;
                continue;
            }
            for (auto& txEvent : MakeResyncTxEvents(std::move(**object), Database, TActivationContext::Now())) {
                const bool versionsRead = co_await ReadChildVersions(txEvent);
                if (!versionsRead) {
                    co_return false;
                }
                batchBytes += txEvent.ByteSizeLong();
                *Batch.AddItems() = std::move(txEvent);
            }
        }
        Batch.SetNextIndex(index);
        Batch.SetFinished(index >= Objects->size());
        co_return true;
    }

    async<bool> ReadChildVersions(TTxEvent& txEvent) {
        for (auto& child : *txEvent.MutableObjects()) {
            if (child.HasVersion()) {
                continue;
            }
            const auto result = co_await ReadObject(TPathId::FromProto(child.GetPathId()));
            const auto* object = std::get_if<std::optional<TDdlObject>>(&result);
            if (!object) {
                co_return false;
            }
            if (*object) {
                child.SetVersion((*object)->Object.GetVersion());
            }
        }
        co_return true;
    }

    async<TReadObjectResult> ReadObject(TPathId pathId) {
        TBackoff backoff(RetryInitialDelay, RetryMaxDelay);
        for (size_t attempt = 1;; ++attempt) {
            auto result = co_await ReadDdlObject(SchemeShardId, MakeTxEventDescribeRequest(pathId));
            if (std::holds_alternative<std::optional<TDdlObject>>(result) || attempt == ReadAttempts) {
                co_return result;
            }
            YDB_LOG_WARN("DdlGateway cannot read an object of a resync",
                {"schemeShardId", SchemeShardId},
                {"pathId", pathId},
                {"reason", GetErrorMessage(result)});
            co_await AsyncSleepFor(backoff.Next());
        }
    }

    const ui64 SchemeShardId;
    const NKikimrScheme::TTxEventPath Database;
    const TResyncObjectsPtr Objects;
    const TResyncBatchRequest Request;
    NKikimrScheme::TEvResyncTxEventsBatch Batch;
};

}

IActor* CreateResyncLister(const TActorId& gateway, ui64 schemeShardId, const TString& database) {
    return new TResyncLister(gateway, schemeShardId, database);
}

IActor* CreateResyncReader(
    ui64 schemeShardId,
    const NKikimrScheme::TTxEventPath& database,
    TResyncObjectsPtr objects,
    const TResyncBatchRequest& request)
{
    return new TResyncReader(schemeShardId, database, std::move(objects), request);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
