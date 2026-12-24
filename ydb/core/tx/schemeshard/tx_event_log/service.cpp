#include "event_builder.h"
#include "service.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/protos/counters_schemeshard.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_path.h>
#include <ydb/core/tx/schemeshard/schemeshard_tx_infly.h>

#include <ydb/library/actors/core/log.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>

#include <algorithm>
#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

namespace {

constexpr ui64 MaxResyncBatchSize = 100;

NActors::TActorId ExtractPipeServerId(const NActors::TActorId& recipient, const NActors::TActorId& selfId) {
    return recipient != selfId ? recipient : NActors::TActorId();
}

bool IsInternalTxType(ETxType txType) {
    switch (txType) {
        case TxSplitTablePartition:
        case TxMergeTablePartition:
        case TxCreateLock:
        case TxDropLock:
            return true;
        default:
            return false;
    }
}

bool IsDoneAtPropose(NKikimrSchemeOp::EOperationType operationType) {
    switch (operationType) {
        case NKikimrSchemeOp::ESchemeOpModifyACL:
        case NKikimrSchemeOp::ESchemeOpAlterLogin:
            return true;
        default:
            return false;
    }
}

TVector<TVector<TSubTxId>> GroupPartsByRequest(const TOperation& operation, size_t requestCount) {
    TVector<TVector<TSubTxId>> partIdsByRequest(requestCount);
    for (TSubTxId partId = 0; partId < operation.RequestIndexByPart.size(); ++partId) {
        partIdsByRequest.at(operation.RequestIndexByPart[partId]).push_back(partId);
    }
    return partIdsByRequest;
}

TVector<NKikimrScheme::TTxEvent> TakeBatch(
    const TVector<NKikimrScheme::TTxEvent>& events,
    const TTxEventLogSettings& settings)
{
    TVector<NKikimrScheme::TTxEvent> batch;
    ui64 batchBytes = 0;
    for (const auto& event : events) {
        batchBytes += event.ByteSizeLong();
        if (!batch.empty() && (batch.size() >= settings.MaxBatchSize || batchBytes > settings.MaxBatchBytes)) {
            break;
        }
        batch.push_back(event);
    }
    return batch;
}

}

TTxEventLogControls::TTxEventLogControls()
    : MaxEntries(100000, 1, 1000000)
    , MaxBytes(512ll << 20, 1, 1ll << 40)
    , MaxBatchSize(1000, 1, 10000)
    , MaxBatchBytes(16 << 20, 1, 128 << 20)
    , MaxEventBytes(32 << 20, 1, 128 << 20)
    , ReadEnabled(1, 0, 1)
    , ReadIntervalDelayMs(0, 0, 60000)
{
}

void TTxEventLogControls::Register(TIntrusivePtr<NKikimr::TControlBoard>& icb) {
    TControlBoard::RegisterSharedControl(MaxEntries, icb->SchemeShardControls.TxEventLogMaxEntries);
    TControlBoard::RegisterSharedControl(MaxBytes, icb->SchemeShardControls.TxEventLogMaxBytes);
    TControlBoard::RegisterSharedControl(MaxBatchSize, icb->SchemeShardControls.TxEventLogMaxBatchSize);
    TControlBoard::RegisterSharedControl(MaxBatchBytes, icb->SchemeShardControls.TxEventLogMaxBatchBytes);
    TControlBoard::RegisterSharedControl(MaxEventBytes, icb->SchemeShardControls.TxEventLogMaxEventBytes);
    TControlBoard::RegisterSharedControl(ReadEnabled, icb->SchemeShardControls.TxEventLogReadEnabled);
    TControlBoard::RegisterSharedControl(ReadIntervalDelayMs, icb->SchemeShardControls.TxEventLogReadIntervalDelayMs);
}

TTxEventLogSettings TTxEventLogControls::Snapshot() const {
    TTxEventLogSettings settings;
    settings.MaxEntries = static_cast<ui64>(static_cast<i64>(MaxEntries));
    settings.MaxBytes = static_cast<ui64>(static_cast<i64>(MaxBytes));
    settings.MaxBatchSize = static_cast<ui64>(static_cast<i64>(MaxBatchSize));
    settings.MaxBatchBytes = static_cast<ui64>(static_cast<i64>(MaxBatchBytes));
    settings.MaxEventBytes = static_cast<ui64>(static_cast<i64>(MaxEventBytes));
    settings.ReadEnabled = static_cast<i64>(ReadEnabled) != 0;
    settings.ReadIntervalDelay = TDuration::MilliSeconds(
        static_cast<ui64>(static_cast<i64>(ReadIntervalDelayMs)));
    return settings;
}

struct TTxEventLogService::TTxReadEventBatch : public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    TTxEventLogService& Service;
    TEvSchemeShard::TEvReadTxEvents::TPtr Event;
    ui64 BatchSize = 0;
    TVector<NKikimrScheme::TTxEvent> Events;
    ui64 StartSeqNo = 1;
    ui64 EndSeqNo = 1;
    bool NeedsResync = false;
    bool ShouldWait = false;

    TTxReadEventBatch(
        TSchemeShard* self,
        TTxEventLogService& service,
        TEvSchemeShard::TEvReadTxEvents::TPtr ev,
        ui64 batchSize)
        : TBase(self)
        , Service(service)
        , Event(std::move(ev))
        , BatchSize(batchSize)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_READ_TX_EVENTS;
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        const auto& request = Event->Get()->Record;
        const ui64 confirmedSeqNo = request.GetConfirmedSeqNo();
        const ui64 fromSeqNo = request.GetFromSeqNo() > 0
            ? request.GetFromSeqNo()
            : std::max(Service.Log.GetStartSeqNo(), confirmedSeqNo + 1);

        NeedsResync = Service.Log.IsOverflowed()
            || (Service.Log.IsResyncRequired() && !request.GetResyncCompleted())
            || fromSeqNo < Service.Log.GetStartSeqNo()
            || fromSeqNo > Service.Log.GetEndSeqNo()
            || fromSeqNo <= confirmedSeqNo;
        ShouldWait = !NeedsResync && fromSeqNo == Service.Log.GetEndSeqNo();
        Events.clear();

        const auto settings = Service.Controls.Snapshot();
        NIceDb::TNiceDb db(txc.DB);
        const auto confirmed = Service.Repository.LoadConfirmedBytes(db, confirmedSeqNo);
        if (!confirmed.Ready) {
            return false;
        }
        if (!NeedsResync && !ShouldWait) {
            auto readResult = Service.Repository.ReadEventBatch(db, fromSeqNo, BatchSize, settings.MaxBatchBytes);
            if (!readResult.Ready) {
                return false;
            }
            Events = std::move(readResult.Events);
        }

        Service.Log.Activate();
        if (Service.Log.IsOverflowed()) {
            Service.Log.ReopenAfterOverflow();
            Service.Repository.SaveLogChanges(db, Service.Log);
        } else {
            if (!NeedsResync) {
                Service.Log.CompleteResync();
                Service.Resync.reset();
            } else if (fromSeqNo > Service.Log.GetEndSeqNo()) {
                Service.Log.RequireResync();
            }
            Service.Log.ConfirmSentUpTo(confirmedSeqNo, confirmed.ConfirmedBytes, settings);
            Service.Repository.SaveLogChanges(db, Service.Log);
        }

        if (NeedsResync) {
            Service.Log.ReportResyncPosition();
        }
        StartSeqNo = Service.Log.GetStartSeqNo();
        EndSeqNo = Service.Log.GetEndSeqNo();
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Service.ReadInFlight = false;
        Service.InFlightReadPipeServerId = {};

        if (Service.InFlightReadDisconnected) {
            Service.InFlightReadDisconnected = false;
            Service.StartStaleEventsCleanup(ctx);
            return;
        }

        const TActorId pipeServerId = ExtractPipeServerId(Event->Recipient, Self->SelfId());
        Service.ReleaseReplacedReader(Event->Sender, ctx);
        if (ShouldWait) {
            Service.WaitingReader = TWaitingReader{Event->Sender, pipeServerId, Event->Cookie};
        } else {
            Service.WaitingReader.reset();
            Service.LastReadAt = ctx.Now();
            const auto status = NeedsResync
                ? NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED
                : NKikimrScheme::TEvTxEventsBatch::STATUS_OK;
            if (NeedsResync) {
                YDB_LOG_INFO_CTX(ctx, "Tx event log requires resync",
                    {"tabletId", Self->TabletID()},
                    {"fromSeqNo", Event->Get()->Record.GetFromSeqNo()},
                    {"startSeqNo", StartSeqNo},
                    {"endSeqNo", EndSeqNo},
                );
            }
            Service.SendBatch(
                Event->Sender,
                Event->Cookie,
                status,
                std::move(Events),
                StartSeqNo,
                EndSeqNo,
                0,
                ctx);
        }

        Service.StartStaleEventsCleanup(ctx);
    }
};

struct TTxEventLogService::TTxStartResync : public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    TTxEventLogService& Service;
    TEvSchemeShard::TEvStartTxEventResync::TPtr Event;
    THolder<TEvSchemeShard::TEvTxEventResyncStarted> Response;

    TTxStartResync(
        TSchemeShard* self,
        TTxEventLogService& service,
        TEvSchemeShard::TEvStartTxEventResync::TPtr ev)
        : TBase(self)
        , Service(service)
        , Event(std::move(ev))
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_START_TX_EVENT_RESYNC;
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        auto logins = ListResyncLogins(*Self);
        auto pathIds = ListResyncPaths(*Self);
        const ui64 maxObjectCount = logins.size() + pathIds.size() * 3 + Self->Indexes.size() + 2;
        const ui64 resyncSeqNo = Service.Log.StartResync(maxObjectCount, Event->Get()->Record.GetMinSeqNo());
        Service.Resync = TResync{
            resyncSeqNo, Service.Log.GetEndSeqNo(), std::move(logins), std::move(pathIds)};
        Service.Repository.SaveLogChanges(db, Service.Log);

        const auto databasePathId = Self->GetCurrentSubDomainPathId();
        Response = MakeHolder<TEvSchemeShard::TEvTxEventResyncStarted>();
        Response->Record.SetStatus(NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        Response->Record.SetResyncSeqNo(Service.Resync->SeqNo);
        Response->Record.SetNextSeqNo(Service.Resync->NextSeqNo);
        Response->Record.SetObjectCount(Service.Resync->CountItems());
        Self->GetDomainKey(databasePathId).ToProto(Response->Record.MutableDatabase()->MutablePathId());
        Response->Record.MutableDatabase()->SetPath(TPath::Init(databasePathId, Self).PathString());
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_NOTICE_CTX(ctx, "Resync of tx events is started",
            {"tabletId", Self->TabletID()},
            {"resyncSeqNo", Response->Record.GetResyncSeqNo()},
            {"objectCount", Response->Record.GetObjectCount()});
        ctx.Send(Event->Sender, Response.Release(), 0, Event->Cookie);
        Service.StartStaleEventsCleanup(ctx);
    }
};

struct TTxEventLogService::TTxReadResyncTxEvents : public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    TTxEventLogService& Service;
    TEvSchemeShard::TEvReadResyncTxEvents::TPtr Event;
    THolder<TEvSchemeShard::TEvResyncTxEventsBatch> Response;

    TTxReadResyncTxEvents(
        TSchemeShard* self,
        TTxEventLogService& service,
        TEvSchemeShard::TEvReadResyncTxEvents::TPtr ev)
        : TBase(self)
        , Service(service)
        , Event(std::move(ev))
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_READ_RESYNC_TX_EVENTS;
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext&, const TActorContext& ctx) override {
        Response = MakeHolder<TEvSchemeShard::TEvResyncTxEventsBatch>();
        auto& record = Response->Record;
        const auto& request = Event->Get()->Record;
        if (!Service.Resync
            || Service.Resync->SeqNo != request.GetResyncSeqNo()
            || Service.Resync->NextSeqNo != Service.Log.GetStartSeqNo())
        {
            record.SetStatus(NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
            return true;
        }

        const ui64 itemCount = Service.Resync->CountItems();
        const ui64 maxBatchBytes = Service.Controls.Snapshot().MaxBatchBytes;
        const ui64 endIndex = std::min<ui64>(itemCount, request.GetFromIndex() + MaxResyncBatchSize);
        ui64 index = request.GetFromIndex();
        for (ui64 batchBytes = 0; index < endIndex && batchBytes < maxBatchBytes; ++index) {
            for (auto& event : BuildItem(index, ctx)) {
                batchBytes += event.ByteSizeLong();
                *record.AddItems() = std::move(event);
            }
        }
        record.SetStatus(NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        record.SetNextIndex(index);
        record.SetFinished(index >= itemCount);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(Event->Sender, Response.Release(), 0, Event->Cookie);
    }

private:
    TVector<NKikimrScheme::TTxEvent> BuildItem(ui64 index, const TActorContext& ctx) {
        const auto& logins = Service.Resync->Logins;
        if (index < logins.size()) {
            return {BuildResyncLoginTxEvent(logins[index], *Self, ctx)};
        }
        const auto pathId = Service.Resync->PathIds[index - logins.size()];
        auto events = BuildResyncTxEvents(pathId, *Self, ctx);
        if (events.empty()) {
            AddVanished(pathId);
        }
        return events;
    }

    void AddVanished(TPathId pathId) {
        auto& vanished = *Response->Record.AddVanished();
        pathId.ToProto(vanished.MutablePathId());
        if (Self->PathsById.contains(pathId)) {
            vanished.SetPath(TPath::Init(pathId, Self).PathString());
        }
    }
};

struct TTxEventLogService::TTxDeleteStaleEvents : public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    TTxEventLogService& Service;

    TTxDeleteStaleEvents(TSchemeShard* self, TTxEventLogService& service)
        : TBase(self)
        , Service(service)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_PURGE_TX_EVENTS;
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        Service.Log.DeleteStaleEvents(Service.Controls.Snapshot().MaxBatchSize);
        Service.Repository.SaveLogChanges(db, Service.Log);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Service.CleanupInFlight = false;
        Service.StartStaleEventsCleanup(ctx);
    }
};

TTxEventLogService::TTxEventLogService(
    TSchemeShard& self,
    TTxEventLog log,
    const TTxEventLogRepository& repository,
    const TTxEventLogControls& controls)
    : Self(self)
    , Log(std::move(log))
    , Repository(repository)
    , Controls(controls)
{
}

void TTxEventLogService::StartGeneration(NIceDb::TNiceDb& db) {
    Log.StartGeneration(Self.Generation());
    Repository.SaveLogChanges(db, Log);
}

bool TTxEventLogService::LoadRequests(NIceDb::TNiceDb& db) {
    auto loadResult = RequestRepository.LoadRequests(db);
    if (!loadResult.Ready) {
        return false;
    }
    for (auto& [txId, requests] : loadResult.Requests) {
        if (const auto* operation = Self.Operations.FindPtr(txId)) {
            (*operation)->TxEventRequests = std::move(requests);
        } else {
            RequestRepository.DeleteRequests(db, txId, requests);
            Log.Activate();
            SkipTxEvent(db);
        }
    }
    return true;
}

void TTxEventLogService::SaveRequests(
    NIceDb::TNiceDb& db,
    const NKikimrScheme::TEvModifySchemeTransaction& record,
    TOperation& operation)
{
    if (!AppData()->FeatureFlags.GetEnableSchemeShardTxEventLog() || Log.IsOverflowed()) {
        return;
    }

    const auto partIdsByRequest = GroupPartsByRequest(operation, record.TransactionSize());
    for (ui32 requestIndex = 0; requestIndex < partIdsByRequest.size(); ++requestIndex) {
        const auto& partIds = partIdsByRequest[requestIndex];
        if (!AnyOf(partIds, [&](TSubTxId partId) { return IsPartRecorded(operation, partId); })) {
            continue;
        }
        auto request = BuildTxEventRequest(
            requestIndex, record.GetTransaction(requestIndex), operation.TxId, partIds, Self);
        if (!FitsLimits(db, request.ByteSizeLong())) {
            YDB_LOG_WARN("Tx event request is too large and is not saved",
                {"tabletId", Self.TabletID()},
                {"txId", operation.TxId},
                {"requestBytes", request.ByteSizeLong()});
            continue;
        }
        RequestRepository.InsertRequest(db, operation.TxId, request);
        operation.TxEventRequests.push_back(std::move(request));
    }
}

TVector<NKikimrScheme::TTxEvent> TTxEventLogService::RegisterOperation(
    NIceDb::TNiceDb& db,
    TOperation& operation,
    const NActors::TActorContext& ctx)
{
    auto requests = std::exchange(operation.TxEventRequests, {});
    RequestRepository.DeleteRequests(db, operation.TxId, requests);
    if (Log.IsOverflowed()) {
        return {};
    }

    const bool enabled = AppData(ctx)->FeatureFlags.GetEnableSchemeShardTxEventLog();
    if (enabled || !requests.empty()) {
        Log.Activate();
    }
    if (!enabled) {
        requests.clear();
    }
    if (HasPartWithoutRequest(operation, requests)) {
        SkipTxEvent(db);
    }

    const auto settings = Controls.Snapshot();
    TVector<NKikimrScheme::TTxEvent> events;
    for (auto& request : requests) {
        auto event = BuildTxEvent(std::move(request), operation, Self, settings.MaxEventBytes, ctx);
        if (event && event->ObjectsSize() == 0) {
            continue;
        }
        if (!event || !FitsLimits(db, event->ByteSizeLong())) {
            YDB_LOG_WARN("Tx event is too large and is not stored",
                {"tabletId", Self.TabletID()},
                {"txId", operation.TxId},
                {"maxEventBytes", settings.MaxEventBytes});
            SkipTxEvent(db);
            continue;
        }
        if (auto registered = Log.RegisterTxEvent(std::move(*event), settings)) {
            events.push_back(std::move(*registered));
        }
        Repository.SaveLogChanges(db, Log);
    }
    return events;
}

bool TTxEventLogService::IsPartRecorded(const TOperation& operation, TSubTxId partId) const {
    if (const auto* txState = Self.FindTx(TOperationId(operation.TxId, partId))) {
        return !txState->Cancel && !IsInternalTxType(txState->TxType);
    }
    return IsDoneAtPropose(operation.Parts.at(partId)->GetModifyScheme().GetOperationType());
}

bool TTxEventLogService::HasPartWithoutRequest(
    const TOperation& operation,
    const TVector<NKikimrScheme::TTxEventRequest>& requests) const
{
    THashSet<TSubTxId> partsWithRequest;
    for (const auto& request : requests) {
        partsWithRequest.insert(request.GetPartIds().begin(), request.GetPartIds().end());
    }
    for (TSubTxId partId = 0; partId < operation.Parts.size(); ++partId) {
        if (!partsWithRequest.contains(partId) && IsPartRecorded(operation, partId)) {
            return true;
        }
    }
    return false;
}

bool TTxEventLogService::FitsLimits(const NIceDb::TNiceDb& db, ui64 recordBytes) const {
    const ui64 commitRedoLimit = ui64(Self.MaxCommitRedoMB) << 19;
    return recordBytes <= Controls.Snapshot().MaxEventBytes
        && db.GetDatabase().GetCommitRedoBytes() + recordBytes < commitRedoLimit;
}

void TTxEventLogService::SkipTxEvent(NIceDb::TNiceDb& db) {
    if (Log.SkipTxEvent()) {
        Repository.SaveLogChanges(db, Log);
    }
}

void TTxEventLogService::PublishTxEvents(
    const TVector<NKikimrScheme::TTxEvent>& events,
    const NActors::TActorContext& ctx)
{
    if (!WaitingReader || (events.empty() && !Log.IsResyncRequired())) {
        return;
    }

    const TWaitingReader reader = *WaitingReader;
    WaitingReader.reset();

    if (!Controls.Snapshot().ReadEnabled) {
        SendOverloaded(reader.ActorId, reader.Cookie, 0, ctx);
        return;
    }

    LastReadAt = ctx.Now();
    if (Log.IsResyncRequired()) {
        Log.ReportResyncPosition();
        SendBatch(
            reader.ActorId,
            reader.Cookie,
            NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED,
            {},
            Log.GetStartSeqNo(),
            Log.GetEndSeqNo(),
            0,
            ctx);
        return;
    }

    auto batch = TakeBatch(events, Controls.Snapshot());
    const ui64 nextSeqNo = batch.back().GetSeqNo() + 1;
    SendBatch(
        reader.ActorId,
        reader.Cookie,
        NKikimrScheme::TEvTxEventsBatch::STATUS_OK,
        std::move(batch),
        Log.GetStartSeqNo(),
        nextSeqNo,
        0,
        ctx);
}

void TTxEventLogService::ReadEventBatch(
    TEvSchemeShard::TEvReadTxEvents::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const auto settings = Controls.Snapshot();
    if (ReadInFlight || !settings.ReadEnabled) {
        SendOverloaded(ev->Sender, ev->Cookie, 0, ctx);
        return;
    }

    if (const ui64 retryAfterMs = ComputeThrottleDelayMs(ctx.Now(), settings); retryAfterMs > 0) {
        SendOverloaded(ev->Sender, ev->Cookie, retryAfterMs, ctx);
        return;
    }

    const ui64 requestedBatch = ev->Get()->Record.GetMaxBatchSize();
    const ui64 batchSize = requestedBatch > 0
        ? std::min(requestedBatch, settings.MaxBatchSize)
        : settings.MaxBatchSize;

    ReadInFlight = true;
    InFlightReadPipeServerId = ExtractPipeServerId(ev->Recipient, Self.SelfId());
    InFlightReadDisconnected = false;
    Self.Execute(new TTxReadEventBatch(&Self, *this, std::move(ev), batchSize), ctx);
}

void TTxEventLogService::StartResync(
    TEvSchemeShard::TEvStartTxEventResync::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    if (!Controls.Snapshot().ReadEnabled) {
        auto response = MakeHolder<TEvSchemeShard::TEvTxEventResyncStarted>();
        response->Record.SetStatus(NKikimrScheme::TEvTxEventsBatch::STATUS_OVERLOADED);
        ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
        return;
    }
    Self.Execute(new TTxStartResync(&Self, *this, std::move(ev)), ctx);
}

void TTxEventLogService::ReadResyncTxEvents(
    TEvSchemeShard::TEvReadResyncTxEvents::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    if (!Controls.Snapshot().ReadEnabled) {
        auto response = MakeHolder<TEvSchemeShard::TEvResyncTxEventsBatch>();
        response->Record.SetStatus(NKikimrScheme::TEvTxEventsBatch::STATUS_OVERLOADED);
        ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
        return;
    }
    Self.Execute(new TTxReadResyncTxEvents(&Self, *this, std::move(ev)), ctx);
}

void TTxEventLogService::StartStaleEventsCleanup(const NActors::TActorContext& ctx) {
    if (!Log.HasStaleEvents() || CleanupInFlight || !Controls.Snapshot().ReadEnabled) {
        return;
    }
    CleanupInFlight = true;
    Self.Execute(new TTxDeleteStaleEvents(&Self, *this), ctx);
}

void TTxEventLogService::ReleaseReplacedReader(
    const NActors::TActorId& newReader,
    const NActors::TActorContext& ctx)
{
    if (WaitingReader && WaitingReader->ActorId != newReader) {
        SendOverloaded(WaitingReader->ActorId, WaitingReader->Cookie, 0, ctx);
        WaitingReader.reset();
    }
}

void TTxEventLogService::DisconnectPipe(const NActors::TActorId& pipeServerId) {
    if (ReadInFlight && InFlightReadPipeServerId && InFlightReadPipeServerId == pipeServerId) {
        InFlightReadDisconnected = true;
    }
    if (WaitingReader && WaitingReader->PipeServerId && WaitingReader->PipeServerId == pipeServerId) {
        WaitingReader.reset();
    }
}

ui64 TTxEventLogService::ComputeThrottleDelayMs(
    TInstant now,
    const TTxEventLogSettings& settings) const
{
    if (settings.ReadIntervalDelay == TDuration::Zero() || LastReadAt == TInstant::Zero() || now < LastReadAt) {
        return 0;
    }
    const TDuration elapsed = now - LastReadAt;
    if (elapsed >= settings.ReadIntervalDelay) {
        return 0;
    }
    return std::max<ui64>(1, (settings.ReadIntervalDelay - elapsed).MilliSeconds());
}

void TTxEventLogService::SendOverloaded(
    const NActors::TActorId& recipient,
    ui64 cookie,
    ui64 retryAfterMs,
    const NActors::TActorContext& ctx) const
{
    SendBatch(
        recipient,
        cookie,
        NKikimrScheme::TEvTxEventsBatch::STATUS_OVERLOADED,
        {},
        Log.GetStartSeqNo(),
        Log.GetEndSeqNo(),
        retryAfterMs,
        ctx);
}

void TTxEventLogService::SendBatch(
    const NActors::TActorId& recipient,
    ui64 cookie,
    NKikimrScheme::TEvTxEventsBatch::EStatus status,
    TVector<NKikimrScheme::TTxEvent> events,
    ui64 startSeqNo,
    ui64 endSeqNo,
    ui64 retryAfterMs,
    const NActors::TActorContext& ctx) const
{
    auto response = MakeHolder<TEvSchemeShard::TEvTxEventsBatch>();
    response->Record.SetStatus(status);
    response->Record.SetStartSeqNo(startSeqNo);
    response->Record.SetEndSeqNo(endSeqNo);
    if (retryAfterMs > 0) {
        response->Record.SetRetryAfterMs(retryAfterMs);
    }
    for (auto& event : events) {
        *response->Record.AddItems() = std::move(event);
    }
    ctx.Send(recipient, response.Release(), 0, cookie);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
