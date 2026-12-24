#include "event_numbering.h"
#include "replication_source.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/protos/base.pb.h>
#include <ydb/core/tx/replication/scheme_events/controls.h>
#include <ydb/core/tx/replication/scheme_events/dispatcher.h>
#include <ydb/core/util/backoff.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <google/protobuf/timestamp.pb.h>

#include <util/generic/deque.h>
#include <util/string/builder.h>

#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_SERVICE

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TEvTxEventsBatch;
using NKikimrScheme::TTxEvent;

constexpr TDuration DisabledCheckInterval = TDuration::Seconds(1);

template <typename TResult>
TError GetError(const TResult& result) {
    if (const auto* timeout = std::get_if<TTimeout>(&result)) {
        return {Ydb::StatusIds::TIMEOUT, timeout->Message};
    }
    return std::get<TError>(result);
}

void FillEventHeader(TEvent& event, const TTxEvent& txEvent, ui64 schemeShardId, ui64 eventSeqNo) {
    event.MutableEventId()->SetProducerId(schemeShardId);
    event.MutableEventId()->SetSeqNo(eventSeqNo);

    const auto createdAt = TInstant::MicroSeconds(txEvent.GetCreatedAtUs());
    event.MutableCreatedTs()->set_seconds(createdAt.Seconds());
    event.MutableCreatedTs()->set_nanos(createdAt.NanoSecondsOfSecond());

    event.MutableCreatedVersion()->SetTxId(txEvent.GetTxId());
    if (txEvent.HasPlanStep()) {
        event.MutableCreatedVersion()->SetStep(txEvent.GetPlanStep());
    }
}

class TReplicationSource final : public NActors::TActorBootstrapped<TReplicationSource> {
public:
    static constexpr char ActorName[] = "REPLICATION_SOURCE";

    TReplicationSource(ui64 schemeShardId, const TString& database, TReplicationSourceClients clients)
        : SchemeShardId(schemeShardId)
        , Database(database)
        , Clients(std::move(clients))
    {
    }

    void Bootstrap() {
        Controls.Register(AppData()->Icb);
        NotSupportedChanges = GetServiceCounters(AppData()->Counters, "replication")
            ->GetSubgroup("subsystem", "scheme_events")
            ->GetCounter("NotSupportedChanges", true);
        Become(&TThis::StateWork);
        Run();
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            sFunc(NActors::TEvents::TEvPoison, PassAway);
        }
    }

    void Run() {
        for (;;) {
            const auto txEvent = co_await ReadNextTxEvent();

            auto result = HandleTxEventOfDatabase(txEvent);
            if (const auto* error = std::get_if<TError>(&result)) {
                LogTxEventFailure("Cannot handle a scheme event", txEvent, *error);
                co_await PauseAfterFailure();
                continue;
            }

            auto& handled = std::get<THandledTxEvent>(result);
            auto numbered = NumberEvents(txEvent, std::move(handled.Events));
            if (const auto* error = std::get_if<TError>(&numbered)) {
                LogTxEventFailure("Cannot number scheme events", txEvent, *error);
                co_await PauseAfterFailure();
                continue;
            }

            ReportNotSupportedChanges(txEvent, handled.NotSupportedChanges);
            co_await PublishAndConfirm(txEvent, std::move(std::get<TVector<TNumberedEvent>>(numbered)));
        }
    }

    THandleResult HandleTxEventOfDatabase(const TTxEvent& txEvent) const {
        const auto& database = txEvent.GetDatabase().GetPath();
        if (database != Database) {
            return THandledTxEvent{.NotSupportedChanges = {TStringBuilder() << "it belongs to database " << database}};
        }
        return HandleTxEvent(txEvent);
    }

    NActors::async<TTxEvent> ReadNextTxEvent() {
        co_await WaitUntilEnabled();
        while (UnconfirmedTxEvents.empty()) {
            co_await ReadTxEvents();
            co_await WaitUntilEnabled();
        }
        co_return UnconfirmedTxEvents.front();
    }

    NActors::async<void> WaitUntilEnabled() {
        while (!Controls.GetSettings().Enabled) {
            co_await NActors::AsyncSleepFor(DisabledCheckInterval);
        }
    }

    NActors::async<void> ReadTxEvents() {
        auto result = co_await Clients.SchemeShard->ReadTxEvents(ConfirmedSeqNo, Controls.GetSettings().ReadBatchSize);
        auto* batch = std::get_if<TEvTxEventsBatch>(&result);
        if (!batch) {
            const auto error = GetError(result);
            YDB_LOG_WARN("Cannot read scheme events",
                {"confirmedSeqNo", ConfirmedSeqNo},
                {"code", Ydb::StatusIds::StatusCode_Name(error.Code)},
                {"message", error.Message});
            co_await PauseAfterFailure();
            co_return;
        }

        switch (batch->GetStatus()) {
            case TEvTxEventsBatch::STATUS_OK:
                ResetFailures();
                for (auto& txEvent : *batch->MutableItems()) {
                    UnconfirmedTxEvents.push_back(std::move(txEvent));
                }
                break;
            case TEvTxEventsBatch::STATUS_OVERLOADED:
                co_await NActors::AsyncSleepFor(
                    TDuration::MilliSeconds(batch->GetRetryAfterMs()) + Controls.GetSettings().RetryInitialDelay);
                break;
            case TEvTxEventsBatch::STATUS_RESYNC_REQUIRED:
                YDB_LOG_ERROR("Scheme events were lost, replication of scheme changes is stopped until a full resync",
                    {"confirmedSeqNo", ConfirmedSeqNo},
                    {"startSeqNo", batch->GetStartSeqNo()},
                    {"endSeqNo", batch->GetEndSeqNo()});
                co_await PauseAfterFailure();
                break;
        }
    }

    void ReportNotSupportedChanges(const TTxEvent& txEvent, const TVector<TString>& changes) const {
        for (const auto& change : changes) {
            NotSupportedChanges->Inc();
            YDB_LOG_WARN("A scheme change is not replicated",
                {"seqNo", txEvent.GetSeqNo()},
                {"txId", txEvent.GetTxId()},
                {"operationType", txEvent.GetOperationType()},
                {"reason", change});
        }
    }

    NActors::async<void> PublishAndConfirm(const TTxEvent& txEvent, TVector<TNumberedEvent> events) {
        for (auto& [eventSeqNo, event] : events) {
            FillEventHeader(event, txEvent, SchemeShardId, eventSeqNo);
            co_await WriteToTopic(txEvent, eventSeqNo, event.SerializeAsString());
        }
        ResetFailures();
        ConfirmedSeqNo = txEvent.GetSeqNo();
        UnconfirmedTxEvents.pop_front();
    }

    NActors::async<void> WriteToTopic(const TTxEvent& txEvent, ui64 eventSeqNo, TString data) {
        for (;;) {
            co_await WaitUntilEnabled();
            const auto result = co_await Clients.TopicWriter->Write(
                eventSeqNo, data, Controls.GetSettings().PublishTimeout);
            if (std::holds_alternative<TOk>(result)) {
                co_return;
            }
            LogTxEventFailure("Cannot publish a scheme event", txEvent, GetError(result));
            co_await PauseAfterFailure();
        }
    }

    NActors::async<void> PauseAfterFailure() {
        if (!FailureBackoff) {
            const auto settings = Controls.GetSettings();
            FailureBackoff.emplace(settings.RetryInitialDelay, settings.RetryMaxDelay);
        }
        co_await NActors::AsyncSleepFor(FailureBackoff->Next());
    }

    void ResetFailures() {
        FailureBackoff.reset();
    }

    void LogTxEventFailure(TStringBuf message, const TTxEvent& txEvent, const TError& error) const {
        YDB_LOG_ERROR(message,
            {"seqNo", txEvent.GetSeqNo()},
            {"txId", txEvent.GetTxId()},
            {"operationType", txEvent.GetOperationType()},
            {"code", Ydb::StatusIds::StatusCode_Name(error.Code)},
            {"message", error.Message});
    }

    const ui64 SchemeShardId;
    const TString Database;
    const TReplicationSourceClients Clients;
    TSchemeEventControls Controls;
    ::NMonitoring::TDynamicCounters::TCounterPtr NotSupportedChanges;
    TDeque<TTxEvent> UnconfirmedTxEvents;
    ui64 ConfirmedSeqNo = 0;
    std::optional<TBackoff> FailureBackoff;
};

}

NActors::IActor* CreateReplicationSource(
    ui64 schemeShardId,
    const TString& database,
    TReplicationSourceClients clients)
{
    return new TReplicationSource(schemeShardId, database, std::move(clients));
}

}
