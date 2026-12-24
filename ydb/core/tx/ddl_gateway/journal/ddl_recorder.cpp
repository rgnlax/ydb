#include "ddl_journal_events.h"
#include "ddl_outcome.h"
#include "ddl_recorder.h"

#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/ddl_gateway/ddl_forwarder.h>
#include <ydb/core/tx/replication/scheme_events/clients/tablet_call.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_import.h>
#include <ydb/core/tx/schemeshard/schemeshard_set_column_constraint.h>
#include <ydb/core/tx/schemeshard/tx_event_log/object_description.h>
#include <ydb/core/util/backoff.h>
#include <ydb/library/actors/async/event.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/async/wait_for_event.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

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

NKikimrSchemeOp::TDescribePath MakeDescribeRequest(const NKikimrDdlGateway::TDdlTarget& target) {
    if (!target.HasPath()) {
        return MakeTxEventDescribeRequest(TPathId::FromProto(target.GetPathId()));
    }
    auto request = MakeTxEventDescribeRequest(TPathId());
    request.ClearSchemeshardId();
    request.ClearPathId();
    request.SetPath(target.GetPath());
    return request;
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
            sFunc(TEvents::TEvPoison, PassAway);
        }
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
            Send(Request->Sender, new TEvDdlGateway::TEvSchemeShardUnavailable(Intent.GetSchemeShardId()), 0, Request->Cookie);
            co_return false;
        }
        co_await ActorRequest<TEvDdlJournal::TEvIntentSaved>(Gateway, new TEvDdlJournal::TEvSaveIntent(TxId, Intent));

        const TActorId sender = Request->Sender;
        Forwarder = Register(CreateDdlForwarder(SelfId(), TEvDdlGateway::TEvForwardDdl::TPtr(
            static_cast<TEventHandle<TEvDdlGateway::TEvForwardDdl>*>(
                new IEventHandle(Gateway, SelfId(), Request->Release().Release(), 0, Request->Cookie)))));
        co_await ReplyReceived.Wait();
        Forwarder = {};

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
                    *target.MutableObjectBefore() = std::move((*object)->Object);
                    for (const auto& index : (*object)->Indexes) {
                        *target.AddIndexPathIdsBefore() = index.GetPathId();
                    }
                }
            }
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
            auto txEvent = CompleteTxEvent(std::move(change), std::move(objectsAfter), TActivationContext::Now());
            if (txEvent) {
                txEvents.push_back(std::move(*txEvent));
            }
        }
        co_return txEvents;
    }

    async<std::optional<TDdlObject>> ReadObjectAfter(NKikimrSchemeOp::TDescribePath request) {
        TBackoff backoff(RetryInitialDelay, RetryMaxDelay);
        for (;;) {
            auto result = co_await ReadObject(request);
            if (auto* object = std::get_if<std::optional<TDdlObject>>(&result)) {
                const bool versionsRead = !*object || co_await ReadIndexVersions(**object);
                if (versionsRead) {
                    co_return std::move(*object);
                }
            } else {
                LogReadFailure(result);
            }
            co_await AsyncSleepFor(backoff.Next());
        }
    }

    async<bool> ReadIndexVersions(TDdlObject& table) {
        for (auto& index : table.Indexes) {
            const auto result = co_await ReadObject(MakeTxEventDescribeRequest(TPathId::FromProto(index.GetPathId())));
            const auto* object = std::get_if<std::optional<TDdlObject>>(&result);
            if (!object) {
                LogReadFailure(result);
                co_return false;
            }
            if (*object) {
                index.SetVersion((*object)->Object.GetVersion());
            }
        }
        co_return true;
    }

    async<TReadObjectResult> ReadObject(NKikimrSchemeOp::TDescribePath request) {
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
    TActorId Forwarder;
    TAutoPtr<IEventHandle> Reply;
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
