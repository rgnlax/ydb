#include "event_numbering.h"
#include "replication_source.h"
#include "upserted_events.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/protos/base.pb.h>
#include <ydb/core/tx/replication/scheme_events/controls.h>
#include <ydb/core/tx/replication/scheme_events/dispatcher.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>
#include <ydb/core/tx/schemeshard/tx_event_log/model.h>
#include <ydb/core/util/backoff.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <google/protobuf/timestamp.pb.h>

#include <util/generic/algorithm.h>
#include <util/generic/deque.h>
#include <util/string/builder.h>

#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_SERVICE

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TEvResyncTxEventsBatch;
using NKikimrScheme::TEvTxEventResyncStarted;
using NKikimrScheme::TEvTxEventsBatch;
using NKikimrScheme::TTxEvent;

constexpr TDuration DisabledCheckInterval = TDuration::Seconds(1);
constexpr TDuration MaxClockSkew = TDuration::Seconds(1);

template <typename TResult>
TError GetError(const TResult& result) {
    if (const auto* timeout = std::get_if<TTimeout>(&result)) {
        return {Ydb::StatusIds::TIMEOUT, timeout->Message};
    }
    return std::get<TError>(result);
}

bool IsLogBehindTopic(const TEvTxEventsBatch& batch, const TLastTopicEvent& lastEvent) {
    const ui64 lastPublishedSeqNo = GetTxEventSeqNo(lastEvent.SeqNo);
    if (lastPublishedSeqNo == 0) {
        return false;
    }
    return lastPublishedSeqNo >= batch.GetEndSeqNo() || AnyOf(batch.GetItems(), [&](const TTxEvent& txEvent) {
        return txEvent.GetSeqNo() <= lastPublishedSeqNo
            && TInstant::MicroSeconds(txEvent.GetCreatedAtUs()) > lastEvent.WrittenAt + MaxClockSkew;
    });
}

TTxEvent MakeResyncTxEvent(const TEvTxEventResyncStarted& started) {
    TTxEvent txEvent;
    txEvent.SetSeqNo(started.GetResyncSeqNo());
    txEvent.SetCreatedAtUs(NActors::TActivationContext::Now().MicroSeconds());
    *txEvent.MutableDatabase() = started.GetDatabase();
    return txEvent;
}

TEvent MakeResyncStarted(const TTxEvent& txEvent) {
    TEvent event;
    event.SetEventType(NKikimrReplicationSchemeEvents::RESYNC_STARTED);
    *event.MutableEntity() = MakeDatabaseRef(txEvent);
    event.MutableResyncStarted()->SetResyncId(txEvent.GetSeqNo());
    return event;
}

TEvent MakeResyncFinished(
    const TTxEvent& txEvent,
    ui64 upsertedCount,
    const TVector<NKikimrScheme::TTxEventPath>& vanished)
{
    TEvent event;
    event.SetEventType(NKikimrReplicationSchemeEvents::RESYNC_FINISHED);
    *event.MutableEntity() = MakeDatabaseRef(txEvent);
    auto& finished = *event.MutableResyncFinished();
    finished.SetResyncId(txEvent.GetSeqNo());
    finished.SetUpsertedCount(upsertedCount);
    for (const auto& path : vanished) {
        auto& entity = *finished.AddVanished();
        entity.SetId(MakeEntityId(path.GetPathId()));
        entity.SetPath(path.GetPath());
    }
    return event;
}

void FillEventHeader(TEvent& event, const TTxEvent& txEvent, ui64 schemeShardId, ui64 eventSeqNo) {
    event.MutableEventId()->SetProducerId(schemeShardId);
    event.MutableEventId()->SetSeqNo(eventSeqNo);

    const auto createdAt = TInstant::MicroSeconds(txEvent.GetCreatedAtUs());
    event.MutableCreatedTs()->set_seconds(createdAt.Seconds());
    event.MutableCreatedTs()->set_nanos(createdAt.NanoSecondsOfSecond());

    if (txEvent.HasTxId()) {
        event.MutableCreatedVersion()->SetTxId(txEvent.GetTxId());
    }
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
    struct TResyncProgress {
        ui64 NextPathIndex = 0;
        ui64 NextObjectIndex = 1;
        ui64 ObjectIndexLimit = 0;
        ui64 UpsertedCount = 0;
        TVector<NKikimrScheme::TTxEventPath> Vanished;
        bool IsFinished = false;
    };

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
        auto result = co_await Clients.SchemeShard->ReadTxEvents(
            ConfirmedSeqNo, Controls.GetSettings().ReadBatchSize, IsResyncCompleted);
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
                if (!IsLogPositionChecked && !co_await CheckLogPosition(*batch)) {
                    co_await PauseAfterFailure();
                    break;
                }
                ResetFailures();
                IsResyncCompleted = false;
                for (auto& txEvent : *batch->MutableItems()) {
                    UnconfirmedTxEvents.push_back(std::move(txEvent));
                }
                break;
            case TEvTxEventsBatch::STATUS_OVERLOADED:
                co_await NActors::AsyncSleepFor(
                    TDuration::MilliSeconds(batch->GetRetryAfterMs()) + Controls.GetSettings().RetryInitialDelay);
                break;
            case TEvTxEventsBatch::STATUS_RESYNC_REQUIRED:
                YDB_LOG_WARN("Scheme events were lost, all objects are published again",
                    {"confirmedSeqNo", ConfirmedSeqNo},
                    {"startSeqNo", batch->GetStartSeqNo()},
                    {"endSeqNo", batch->GetEndSeqNo()});
                if (!co_await Resync()) {
                    co_await PauseAfterFailure();
                }
                break;
        }
    }

    NActors::async<std::optional<TLastTopicEvent>> FindLastEvent() {
        const auto lastEvent = co_await Clients.TopicWriter->FindLastEvent(Controls.GetSettings().PublishTimeout);
        if (!std::holds_alternative<TLastTopicEvent>(lastEvent)) {
            LogResyncFailure("Cannot find the last event in the topic", GetError(lastEvent));
            co_return std::nullopt;
        }
        co_return std::get<TLastTopicEvent>(lastEvent);
    }

    NActors::async<bool> CheckLogPosition(const TEvTxEventsBatch& batch) {
        const auto lastEvent = co_await FindLastEvent();
        if (!lastEvent) {
            co_return false;
        }
        const ui64 lastPublishedSeqNo = GetTxEventSeqNo(lastEvent->SeqNo);
        if (IsLogBehindTopic(batch, *lastEvent)) {
            YDB_LOG_WARN("The log has returned to numbers already used in the topic, all objects are published again",
                {"endSeqNo", batch.GetEndSeqNo()},
                {"lastPublishedSeqNo", lastPublishedSeqNo},
                {"lastWrittenAt", lastEvent->WrittenAt});
            co_await Resync();
            co_return false;
        }
        IsLogPositionChecked = AnyOf(batch.GetItems(), [&](const TTxEvent& txEvent) {
            return txEvent.GetSeqNo() >= lastPublishedSeqNo;
        });
        co_return true;
    }

    NActors::async<bool> Resync() {
        IsResyncCompleted = false;
        const auto lastEvent = co_await FindLastEvent();
        if (!lastEvent) {
            co_return false;
        }
        auto result = co_await Clients.SchemeShard->StartResync(GetTxEventSeqNo(lastEvent->SeqNo) + 1);
        const auto* started = std::get_if<TEvTxEventResyncStarted>(&result);
        if (!started) {
            LogResyncFailure("Cannot start a resync", GetError(result));
            co_return false;
        }
        if (started->GetStatus() != TEvTxEventsBatch::STATUS_OK) {
            co_return false;
        }

        const auto resync = MakeResyncTxEvent(*started);
        co_await PublishResyncEvent(
            resync, MakeEventSeqNo(resync.GetSeqNo(), 0, NKikimrReplicationSchemeEvents::RESYNC_STARTED),
            MakeResyncStarted(resync));

        TResyncProgress progress;
        progress.ObjectIndexLimit =
            (started->GetNextSeqNo() - started->GetResyncSeqNo()) * NSchemeShard::MaxObjectsPerSeqNo;
        while (!progress.IsFinished) {
            if (!co_await PublishResyncBatch(resync, progress)) {
                co_return false;
            }
        }

        co_await PublishResyncEvent(
            resync,
            MakeEventSeqNo(
                resync.GetSeqNo(), progress.NextObjectIndex, NKikimrReplicationSchemeEvents::RESYNC_FINISHED),
            MakeResyncFinished(resync, progress.UpsertedCount, progress.Vanished));
        ResetFailures();
        ConfirmedSeqNo = started->GetNextSeqNo() - 1;
        IsResyncCompleted = true;
        IsLogPositionChecked = true;
        co_return true;
    }

    NActors::async<bool> PublishResyncBatch(const TTxEvent& resync, TResyncProgress& progress) {
        auto result = co_await Clients.SchemeShard->ReadResyncTxEvents(resync.GetSeqNo(), progress.NextPathIndex);
        auto* batch = std::get_if<TEvResyncTxEventsBatch>(&result);
        if (!batch) {
            LogResyncFailure("Cannot read objects of a resync", GetError(result));
            co_return false;
        }
        if (batch->GetStatus() != TEvTxEventsBatch::STATUS_OK) {
            co_return false;
        }

        for (auto& txEvent : *batch->MutableItems()) {
            txEvent.SetSeqNo(resync.GetSeqNo());
            txEvent.SetIsResync(true);
            if (!co_await PublishUpsertedObject(txEvent, progress)) {
                co_return false;
            }
        }
        progress.Vanished.insert(progress.Vanished.end(), batch->GetVanished().begin(), batch->GetVanished().end());
        progress.NextPathIndex = batch->GetNextIndex();
        progress.IsFinished = batch->GetFinished();
        co_return true;
    }

    NActors::async<bool> PublishUpsertedObject(const TTxEvent& txEvent, TResyncProgress& progress) {
        auto result = HandleTxEventOfDatabase(txEvent);
        if (const auto* error = std::get_if<TError>(&result)) {
            LogTxEventFailure("Cannot handle an object of a resync", txEvent, *error);
            co_return false;
        }

        auto& handled = std::get<THandledTxEvent>(result);
        ReportNotSupportedChanges(txEvent, handled.NotSupportedChanges);
        if (handled.Events.empty()) {
            co_return true;
        }
        if (progress.NextObjectIndex + txEvent.ObjectsSize() >= progress.ObjectIndexLimit) {
            LogTxEventFailure("A resync has more objects than expected", txEvent, TError{
                Ydb::StatusIds::INTERNAL_ERROR,
                TStringBuilder() << "The limit is " << progress.ObjectIndexLimit,
            });
            co_return false;
        }
        auto numbered = NumberEvents(txEvent, std::move(handled.Events), progress.NextObjectIndex);
        if (const auto* error = std::get_if<TError>(&numbered)) {
            LogTxEventFailure("Cannot number events of a resync", txEvent, *error);
            co_return false;
        }
        for (auto& [eventSeqNo, event] : std::get<TVector<TNumberedEvent>>(numbered)) {
            progress.UpsertedCount += ConvertCreatedToUpserted(event);
            co_await PublishResyncEvent(txEvent, eventSeqNo, std::move(event));
        }
        progress.NextObjectIndex += txEvent.ObjectsSize();
        co_return true;
    }

    NActors::async<void> PublishResyncEvent(const TTxEvent& txEvent, ui64 eventSeqNo, TEvent event) {
        FillEventHeader(event, txEvent, SchemeShardId, eventSeqNo);
        co_await WriteToTopic(txEvent, eventSeqNo, event.SerializeAsString());
    }

    void LogResyncFailure(TStringBuf message, const TError& error) const {
        YDB_LOG_ERROR(message,
            {"confirmedSeqNo", ConfirmedSeqNo},
            {"code", Ydb::StatusIds::StatusCode_Name(error.Code)},
            {"message", error.Message});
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
    bool IsResyncCompleted = false;
    bool IsLogPositionChecked = false;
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
