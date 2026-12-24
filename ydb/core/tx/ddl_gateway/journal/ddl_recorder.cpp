#include "ddl_journal_events.h"
#include "ddl_outcome.h"
#include "ddl_recorder.h"

#include <ydb/core/base/path.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/ddl_gateway/ddl_forwarder.h>
#include <ydb/core/tx/replication/scheme_events/clients/tablet_call.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_import.h>
#include <ydb/core/tx/schemeshard/schemeshard_set_column_constraint.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>
#include <ydb/core/tx/schemeshard/tx_event_log/object_description.h>
#include <ydb/core/util/backoff.h>
#include <ydb/library/actors/async/event.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/async/wait_for_event.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_PROXY

namespace NKikimr::NDdlGateway {

namespace {

using namespace NActors;
using namespace NSchemeShard;
using NReplication::NSchemeEvents::CallTablet;
using NReplication::NSchemeEvents::TCallResult;
using NReplication::NSchemeEvents::TError;

using TReadObjectResult = TCallResult<std::optional<TDdlObject>>;

constexpr TDuration RetryInitialDelay = TDuration::MilliSeconds(50);
constexpr TDuration RetryMaxDelay = TDuration::Seconds(5);
constexpr size_t ReadBeforeAttempts = 5;

NKikimrSchemeOp::TDescribePath MakeDescribeRequest(const TString& path) {
    auto request = MakeTxEventDescribeRequest(TPathId());
    request.ClearSchemeshardId();
    request.ClearPathId();
    request.SetPath(path);
    return request;
}

NKikimrSchemeOp::TDescribePath MakeDescribeRequest(const NKikimrDdlGateway::TDdlTarget& target) {
    return target.HasPath()
        ? MakeDescribeRequest(target.GetPath())
        : MakeTxEventDescribeRequest(TPathId::FromProto(target.GetPathId()));
}

bool MayDdlBeApplied(IEventHandle& reply) {
    switch (reply.GetTypeRewrite()) {
        case TEvSchemeShard::TEvModifySchemeTransactionResult::EventType: {
            const auto status = reply.Get<TEvSchemeShard::TEvModifySchemeTransactionResult>()->Record.GetStatus();
            return status == NKikimrScheme::StatusAccepted || status == NKikimrScheme::StatusSuccess;
        }
        case TEvIndexBuilder::TEvCreateResponse::EventType: {
            const auto& record = reply.Get<TEvIndexBuilder::TEvCreateResponse>()->Record;
            return record.GetStatus() == Ydb::StatusIds::SUCCESS
                && record.GetSchemeStatus() != NKikimrScheme::StatusAlreadyExists;
        }
        case TEvSetColumnConstraint::TEvCreateResponse::EventType:
            return reply.Get<TEvSetColumnConstraint::TEvCreateResponse>()->Record.GetStatus() == Ydb::StatusIds::SUCCESS;
        default:
            return true;
    }
}

TPathId FindDatabasePathId(const TVector<std::optional<TDdlObject>>& objects) {
    const auto* object = FindIfPtr(objects, [](const auto& item) { return item.has_value(); });
    return object ? (*object)->DatabasePathId : TPathId();
}

const NKikimrScheme::TTxEventPath* FindDatabaseBefore(const NKikimrDdlGateway::TDdlChange& change) {
    const auto* target = FindIfPtr(change.GetTargets(), [](const auto& item) { return item.HasDatabaseBefore(); });
    return target ? &target->GetDatabaseBefore() : nullptr;
}

NKikimrScheme::TTxEventPath MakeDatabase(const TDdlObject& object) {
    NKikimrScheme::TTxEventPath database;
    database.SetPath(object.Object.GetPath());
    *database.MutablePathId() = object.Object.GetPathId();
    return database;
}

class TDdlRecorder final : public TActorBootstrapped<TDdlRecorder> {
public:
    static constexpr char ActorName[] = "DDL_GATEWAY_RECORDER";

    TDdlRecorder(
        const TActorId& gateway,
        ui64 txId,
        NKikimrDdlGateway::TDdlIntent intent,
        TEvDdlGateway::TEvForwardDdl::TPtr request)
        : Gateway(gateway)
        , TxId(txId)
        , Intent(std::move(intent))
        , Request(std::move(request))
    {
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
        Run();
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            fFunc(TEvSchemeShard::TEvModifySchemeTransactionResult::EventType, SaveReply);
            fFunc(TEvIndexBuilder::TEvCreateResponse::EventType, SaveReply);
            fFunc(TEvSetColumnConstraint::TEvCreateResponse::EventType, SaveReply);
            fFunc(TEvImport::TEvCreateImportResponse::EventType, SaveReply);
            fFunc(TEvDdlGateway::TEvSchemeShardUnavailable::EventType, SaveReply);
            IgnoreFunc(TEvents::TEvGone);
            sFunc(TEvents::TEvPoison, Stop);
        }
    }

    void Stop() {
        if (Request && !IsReplied) {
            RejectRequest();
        }
        PassAway();
    }

    void RejectRequest() {
        IsReplied = true;
        Send(
            Request->Sender,
            new TEvDdlGateway::TEvSchemeShardUnavailable(Intent.GetSchemeShardId()),
            0,
            Request->Cookie);
    }

    void SaveReply(TAutoPtr<IEventHandle>& ev) {
        Reply = ev.Release();
        ReplyReceived.NotifyOne();
    }

    void Run() {
        bool mayBeApplied = true;
        if (Request) {
            mayBeApplied = co_await ExecuteRequest();
        }

        TVector<NKikimrScheme::TTxEvent> txEvents;
        if (mayBeApplied) {
            co_await WaitCompletion();
            txEvents = co_await CollectTxEvents();
        }

        Send(Gateway, new TEvDdlJournal::TEvDdlFinished(TxId, std::move(txEvents)));
        PassAway();
    }

    async<bool> ExecuteRequest() {
        const bool objectsRead = co_await ReadObjectsBefore();
        if (!objectsRead) {
            RejectRequest();
            co_return false;
        }
        co_await ActorRequest<TEvDdlJournal::TEvIntentSaved>(Gateway, new TEvDdlJournal::TEvSaveIntent(TxId, Intent));

        const TActorId sender = Request->Sender;
        Forwarder = Register(CreateDdlForwarder(SelfId(), TEvDdlGateway::TEvForwardDdl::TPtr(
            static_cast<TEventHandle<TEvDdlGateway::TEvForwardDdl>*>(
                new IEventHandle(Gateway, SelfId(), Request->Release().Release(), 0, Request->Cookie)))));
        co_await ReplyReceived.Wait();
        Forwarder = {};

        IsReplied = true;
        const bool mayBeApplied = MayDdlBeApplied(*Reply);
        Forward(Reply, sender);
        if (Intent.GetIsLongOperation()) {
            Send(Gateway, new TEvDdlJournal::TEvDdlAccepted(TxId));
        }
        co_return mayBeApplied;
    }

    async<bool> ReadObjectsBefore() {
        for (auto& change : *Intent.MutableChanges()) {
            for (auto& target : *change.MutableTargets()) {
                auto result = co_await ReadObjectBefore(MakeDescribeRequest(target));
                auto* object = std::get_if<std::optional<TDdlObject>>(&result);
                if (!object) {
                    LogReadFailure(result);
                    co_return false;
                }
                if (*object) {
                    const bool isDatabaseRead = co_await ReadDatabaseBefore(
                        (*object)->DatabasePathId, change.GetTxEvent().GetDatabase(), target);
                    if (!isDatabaseRead) {
                        co_return false;
                    }
                    *target.MutableObjectBefore() = std::move((*object)->Object);
                    for (auto& child : (*object)->Children) {
                        *target.AddChildrenBefore() = std::move(child);
                    }
                }
            }
        }
        co_return true;
    }

    async<bool> ReadDatabaseBefore(
        TPathId databasePathId,
        const NKikimrScheme::TTxEventPath& journalDatabase,
        NKikimrDdlGateway::TDdlTarget& target)
    {
        if (databasePathId == TPathId::FromProto(journalDatabase.GetPathId())) {
            co_return true;
        }
        const auto result = co_await ReadObjectBefore(MakeTxEventDescribeRequest(databasePathId));
        const auto* database = std::get_if<std::optional<TDdlObject>>(&result);
        if (!database) {
            LogReadFailure(result);
            co_return false;
        }
        if (*database) {
            *target.MutableDatabaseBefore() = MakeDatabase(**database);
        }
        co_return true;
    }

    async<TReadObjectResult> ReadObjectBefore(NKikimrSchemeOp::TDescribePath request) {
        TBackoff backoff(RetryInitialDelay, RetryMaxDelay);
        for (size_t attempt = 1;; ++attempt) {
            auto result = co_await ReadObject(request);
            if (std::holds_alternative<std::optional<TDdlObject>>(result) || attempt == ReadBeforeAttempts) {
                co_return result;
            }
            LogReadFailure(result);
            co_await AsyncSleepFor(backoff.Next());
        }
    }

    async<void> WaitCompletion() {
        TBackoff backoff(RetryInitialDelay, RetryMaxDelay);
        for (;;) {
            const auto result = co_await CallTablet<TEvSchemeShard::TEvNotifyTxCompletionResult>(
                Intent.GetSchemeShardId(),
                MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>(TxId));
            if (std::holds_alternative<TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr>(result)) {
                co_return;
            }
            co_await AsyncSleepFor(backoff.Next());
        }
    }

    async<TVector<NKikimrScheme::TTxEvent>> CollectTxEvents() {
        TVector<NKikimrScheme::TTxEvent> txEvents;
        for (auto& change : *Intent.MutableChanges()) {
            TVector<std::optional<TDdlObject>> objectsAfter;
            for (const auto& target : change.GetTargets()) {
                objectsAfter.push_back(co_await ReadObjectAfter(MakeDescribeRequest(target)));
            }
            co_await CorrectDatabase(change, objectsAfter);
            auto createdDirectories = co_await ReadCreatedDirectories(
                change.GetTxEvent().GetDatabase().GetPath(), objectsAfter);
            auto txEvent = CompleteTxEvent(
                std::move(change),
                std::move(objectsAfter),
                std::move(createdDirectories),
                TActivationContext::Now());
            if (txEvent) {
                co_await ReadChildVersions(*txEvent);
                txEvents.push_back(std::move(*txEvent));
            }
        }
        co_return txEvents;
    }

    async<void> CorrectDatabase(
        NKikimrDdlGateway::TDdlChange& change,
        const TVector<std::optional<TDdlObject>>& objectsAfter)
    {
        auto& database = *change.MutableTxEvent()->MutableDatabase();
        if (const auto* databaseBefore = FindDatabaseBefore(change)) {
            database = *databaseBefore;
        }
        const auto databasePathId = FindDatabasePathId(objectsAfter);
        if (!databasePathId || databasePathId == TPathId::FromProto(database.GetPathId())) {
            co_return;
        }
        const auto described = co_await ReadObjectAfter(MakeTxEventDescribeRequest(databasePathId));
        if (described) {
            database = MakeDatabase(*described);
        }
    }

    async<TVector<TDdlObject>> ReadCreatedDirectories(
        const TString& database,
        const TVector<std::optional<TDdlObject>>& objects)
    {
        TVector<TDdlObject> directories;
        for (const auto& object : objects) {
            bool isCreated = object && object->CreateTxId == TxId;
            TString path = object ? object->Object.GetPath() : TString();
            while (isCreated) {
                path = TString(ExtractParent(path));
                if (path.size() <= database.size() || !VisitedDirectories.insert(path).second) {
                    break;
                }
                auto directory = co_await ReadObjectAfter(MakeDescribeRequest(path));
                isCreated = directory
                    && directory->CreateTxId == TxId
                    && directory->Object.GetPathType() == NKikimrSchemeOp::EPathTypeDir;
                if (isCreated) {
                    directories.push_back(std::move(*directory));
                }
            }
        }
        SortBy(directories, [](const TDdlObject& directory) { return directory.Object.GetPath(); });
        co_return directories;
    }

    async<void> ReadChildVersions(NKikimrScheme::TTxEvent& txEvent) {
        for (auto& object : *txEvent.MutableObjects()) {
            const bool isDropped = object.HasTxType() && IsDrop(static_cast<ETxType>(object.GetTxType()));
            if (object.HasVersion() || isDropped) {
                continue;
            }
            const auto child = co_await ReadObjectAfter(
                MakeTxEventDescribeRequest(TPathId::FromProto(object.GetPathId())));
            if (!child) {
                continue;
            }
            object.SetVersion(child->Object.GetVersion());
            if (child->CreateTxId == TxId && child->CreateStep) {
                txEvent.SetPlanStep(child->CreateStep);
            }
        }
    }

    async<std::optional<TDdlObject>> ReadObjectAfter(NKikimrSchemeOp::TDescribePath request) {
        TBackoff backoff(RetryInitialDelay, RetryMaxDelay);
        for (;;) {
            auto result = co_await ReadObject(request);
            if (auto* object = std::get_if<std::optional<TDdlObject>>(&result)) {
                co_return std::move(*object);
            }
            LogReadFailure(result);
            co_await AsyncSleepFor(backoff.Next());
        }
    }

    async<TReadObjectResult> ReadObject(NKikimrSchemeOp::TDescribePath request) {
        auto result = co_await DescribeObject(std::move(request));
        auto* object = std::get_if<std::optional<TDdlObject>>(&result);
        if (!object || !*object || !(*object)->Object.HasSourcePath()) {
            co_return result;
        }

        auto sourceResult = co_await DescribeObject(MakeDescribeRequest((*object)->Object.GetSourcePath()));
        const auto* source = std::get_if<std::optional<TDdlObject>>(&sourceResult);
        if (!source) {
            co_return sourceResult;
        }
        if (*source) {
            *(*object)->Object.MutableSourcePathId() = (*source)->Object.GetPathId();
        }
        co_return result;
    }

    async<TReadObjectResult> DescribeObject(NKikimrSchemeOp::TDescribePath request) {
        auto result = co_await CallTablet<TEvSchemeShard::TEvDescribeSchemeResult>(
            Intent.GetSchemeShardId(),
            MakeHolder<TEvSchemeShard::TEvDescribeScheme>(request));
        auto* reply = std::get_if<TEvSchemeShard::TEvDescribeSchemeResult::TPtr>(&result);
        if (!reply) {
            co_return TError{Ydb::StatusIds::UNAVAILABLE, "SchemeShard is unavailable"};
        }

        const auto& record = (*reply)->Get()->GetRecord();
        switch (record.GetStatus()) {
            case NKikimrScheme::StatusSuccess:
                co_return std::optional<TDdlObject>(ParseDdlObject(record));
            case NKikimrScheme::StatusPathDoesNotExist:
                co_return std::optional<TDdlObject>();
            default:
                co_return TError{Ydb::StatusIds::UNAVAILABLE, record.GetReason()};
        }
    }

    void LogReadFailure(const TReadObjectResult& result) const {
        const auto* error = std::get_if<TError>(&result);
        YDB_LOG_WARN("DdlGateway cannot read an object of a DDL",
            {"txId", TxId},
            {"schemeShardId", Intent.GetSchemeShardId()},
            {"reason", error ? error->Message : TString()});
    }

    void PassAway() override {
        if (Forwarder) {
            Send(Forwarder, new TEvents::TEvPoison());
        }
        TActorBootstrapped::PassAway();
    }

    const TActorId Gateway;
    const ui64 TxId;
    NKikimrDdlGateway::TDdlIntent Intent;
    const TEvDdlGateway::TEvForwardDdl::TPtr Request;
    THashSet<TString> VisitedDirectories;
    TActorId Forwarder;
    TAutoPtr<IEventHandle> Reply;
    bool IsReplied = false;
    TAsyncEvent ReplyReceived;
};

}

IActor* CreateDdlRecorder(
    const TActorId& gateway,
    ui64 txId,
    NKikimrDdlGateway::TDdlIntent intent,
    TEvDdlGateway::TEvForwardDdl::TPtr request)
{
    return new TDdlRecorder(gateway, txId, std::move(intent), std::move(request));
}

IActor* CreateInterruptedDdlRecorder(const TActorId& gateway, ui64 txId, NKikimrDdlGateway::TDdlIntent intent) {
    return new TDdlRecorder(gateway, txId, std::move(intent), {});
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
