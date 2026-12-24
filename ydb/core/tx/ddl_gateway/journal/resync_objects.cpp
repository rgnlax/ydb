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

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_PROXY

namespace NKikimr::NDdlGateway {

namespace {

using namespace NActors;
using namespace NSchemeShard;
using NKikimrScheme::TEvTxEventsBatch;
using NKikimrScheme::TTxEvent;

constexpr TDuration RetryInitialDelay = TDuration::MilliSeconds(50);
constexpr TDuration RetryMaxDelay = TDuration::Seconds(5);
constexpr size_t ReadAttempts = 12;
constexpr ui64 MaxBatchSize = 100;

bool HasListedChildren(NKikimrSchemeOp::EPathType pathType) {
    return pathType == NKikimrSchemeOp::EPathTypeDir || pathType == NKikimrSchemeOp::EPathTypeColumnStore;
}

TListedObject MakeListedObject(const TString& parentPath, const NKikimrSchemeOp::TDirEntry& child) {
    TListedObject listed;
    listed.Object.SetPath(parentPath + "/" + child.GetName());
    listed.Object.SetPathType(child.GetPathType());
    TPathId(child.GetSchemeshardId(), child.GetPathId()).ToProto(listed.Object.MutablePathId());
    listed.ParentLocalPathId = child.GetParentPathId();
    return listed;
}

class TResyncLister final : public TActorBootstrapped<TResyncLister> {
public:
    static constexpr char ActorName[] = "DDL_GATEWAY_RESYNC_LISTER";

    TResyncLister(const TActorId& gateway, ui64 schemeShardId, const TString& database)
        : Gateway(gateway)
        , SchemeShardId(schemeShardId)
        , Database(database)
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
        while (!PendingPaths.empty()) {
            const TString path = std::move(PendingPaths.front());
            PendingPaths.pop_front();
            const auto children = co_await ReadChildrenUntilSuccess(path);
            for (const auto& child : children) {
                AddObject(path, child);
            }
        }
        Send(Gateway, new TEvDdlJournal::TEvResyncListed(SchemeShardId, std::move(Objects)));
        PassAway();
    }

    async<TChildren> ReadChildrenUntilSuccess(TString path) {
        TBackoff backoff(RetryInitialDelay, RetryMaxDelay);
        for (;;) {
            auto result = co_await ReadChildren(SchemeShardId, path);
            auto* children = std::get_if<std::optional<TChildren>>(&result);
            if (children && *children) {
                co_return std::move(**children);
            }
            if (children && path != Database) {
                co_return TChildren();
            }
            YDB_LOG_WARN("DdlGateway cannot list objects of a resync",
                {"schemeShardId", SchemeShardId},
                {"path", path},
                {"reason", GetErrorMessage(result)});
            co_await AsyncSleepFor(backoff.Next());
        }
    }

    void AddObject(const TString& parentPath, const NKikimrSchemeOp::TDirEntry& child) {
        if (!child.GetCreateFinished() || !FindCreateOperation(child.GetPathType())) {
            return;
        }
        Objects.push_back(MakeListedObject(parentPath, child));
        if (HasListedChildren(child.GetPathType())) {
            PendingPaths.push_back(Objects.back().Object.GetPath());
        }
    }

    const TActorId Gateway;
    const ui64 SchemeShardId;
    const TString Database;
    TDeque<TString> PendingPaths;
    TVector<TListedObject> Objects;
};

class TResyncReader final : public TActorBootstrapped<TResyncReader> {
public:
    static constexpr char ActorName[] = "DDL_GATEWAY_RESYNC_READER";

    TResyncReader(
        ui64 schemeShardId,
        const NKikimrScheme::TTxEventPath& database,
        std::shared_ptr<const TResyncList> list,
        const TResyncBatchRequest& request)
        : SchemeShardId(schemeShardId)
        , Database(database)
        , List(std::move(list))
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
        const ui64 endIndex = Min<ui64>(List->size(), Request.FromIndex + MaxBatchSize);
        ui64 index = Request.FromIndex;
        for (ui64 batchBytes = 0; index < endIndex && batchBytes < Request.MaxBatchBytes; ++index) {
            const auto& path = List->at(index);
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
        Batch.SetFinished(index >= List->size());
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
    const std::shared_ptr<const TResyncList> List;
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
    std::shared_ptr<const TResyncList> list,
    const TResyncBatchRequest& request)
{
    return new TResyncReader(schemeShardId, database, std::move(list), request);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
