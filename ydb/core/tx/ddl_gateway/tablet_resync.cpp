#include "tablet_impl.h"

#include <util/generic/algorithm.h>

#include <utility>

namespace NKikimr::NDdlGateway {

using namespace NActors;
using NKikimrScheme::TEvTxEventsBatch;
using NSchemeShard::TEvSchemeShard::TEvResyncTxEventsBatch;
using NSchemeShard::TEvSchemeShard::TEvTxEventResyncStarted;

namespace {

constexpr TDuration ResyncStartTimeout = TDuration::Seconds(10);
constexpr ui64 MaxObjectsPerPath = 64;

THolder<TEvTxEventResyncStarted> MakeResyncOverloaded() {
    auto response = MakeHolder<TEvTxEventResyncStarted>();
    response->Record.SetStatus(TEvTxEventsBatch::STATUS_OVERLOADED);
    return response;
}

}

class TDdlGateway::TTxStartResync final : public NTabletFlatExecutor::TTransactionBase<TDdlGateway> {
public:
    TTxStartResync(TDdlGateway* self, ui64 schemeShardId, ui64 startId, TResyncObjectsPtr objects)
        : TTransactionBase(self)
        , SchemeShardId(schemeShardId)
        , StartId(startId)
        , Objects(std::move(objects))
    {
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        auto& journal = Self->SchemeShardIdToJournal.at(SchemeShardId);
        if (!IsStarting(journal)) {
            return true;
        }
        NIceDb::TNiceDb db(txc.DB);
        const ui64 resyncSeqNo = journal.TxEventLog.StartResync((Objects->size() + 1) * MaxObjectsPerPath);
        journal.Resync = TResync{resyncSeqNo, journal.TxEventLog.GetEndSeqNo(), Objects};
        Self->JournalRepository.SaveLogChanges(db, SchemeShardId, journal.TxEventLog);

        Response = MakeHolder<TEvTxEventResyncStarted>();
        Response->Record.SetStatus(TEvTxEventsBatch::STATUS_OK);
        Response->Record.SetResyncSeqNo(journal.Resync->SeqNo);
        Response->Record.SetNextSeqNo(journal.Resync->NextSeqNo);
        Response->Record.SetObjectCount(Objects->size());
        *Response->Record.MutableDatabase() = journal.Database;
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        auto& journal = Self->SchemeShardIdToJournal.at(SchemeShardId);
        if (!Response || !IsStarting(journal)) {
            return;
        }
        ctx.Send(journal.ResyncStart->Request->Sender, Response.Release(), 0, journal.ResyncStart->Request->Cookie);
        Self->ResumeDdls(SchemeShardId);
        Self->StartStaleTxEventsCleanup(SchemeShardId, ctx);
    }

private:
    bool IsStarting(const TJournal& journal) const {
        return journal.ResyncStart && journal.ResyncStart->Id == StartId;
    }

    const ui64 SchemeShardId;
    const ui64 StartId;
    const TResyncObjectsPtr Objects;
    THolder<TEvTxEventResyncStarted> Response;
};

bool TDdlGateway::IsResyncStarting(ui64 schemeShardId) const {
    const auto* journal = SchemeShardIdToJournal.FindPtr(schemeShardId);
    return journal && journal->ResyncStart;
}

bool TDdlGateway::HasRunningDdl(ui64 schemeShardId) const {
    return AnyOf(TxIdToRecorder, [&](const auto& item) {
        return item.second.SchemeShardId == schemeShardId && DdlQueue.Contains(item.first);
    });
}

void TDdlGateway::Handle(TEvStartTxEventResync::TPtr& ev) {
    const auto schemeShardId = FindOpenJournal(ev->Get()->Record.GetDatabase());
    if (!schemeShardId) {
        Send(ev->Sender, MakeResyncOverloaded().Release(), 0, ev->Cookie);
        return;
    }
    CancelResyncStart(*schemeShardId);

    const ui64 startId = ++LastResyncStartId;
    auto& start = SchemeShardIdToJournal.at(*schemeShardId).ResyncStart.emplace();
    start.Id = startId;
    start.Request = std::move(ev);
    Schedule(ResyncStartTimeout, new TEvDdlJournal::TEvResyncStartExpired(*schemeShardId, startId));
    ListResyncObjects(*schemeShardId);
}

void TDdlGateway::ListResyncObjects(ui64 schemeShardId) {
    if (!IsResyncStarting(schemeShardId) || HasRunningDdl(schemeShardId)) {
        return;
    }
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    if (!journal.ResyncStart->Lister) {
        journal.ResyncStart->Lister = Register(
            CreateResyncLister(SelfId(), schemeShardId, journal.Database.GetPath()));
    }
}

void TDdlGateway::Handle(TEvDdlJournal::TEvResyncListed::TPtr& ev, const TActorContext& ctx) {
    const ui64 schemeShardId = ev->Get()->SchemeShardId;
    if (!IsResyncStarting(schemeShardId)) {
        return;
    }
    const auto& start = *SchemeShardIdToJournal.at(schemeShardId).ResyncStart;
    if (start.Lister != ev->Sender) {
        return;
    }
    if (!ev->Get()->Objects) {
        return CancelResyncStart(schemeShardId);
    }
    Execute(new TTxStartResync(this, schemeShardId, start.Id, ev->Get()->Objects), ctx);
}

void TDdlGateway::Handle(TEvDdlJournal::TEvResyncStartExpired::TPtr& ev) {
    const ui64 schemeShardId = ev->Get()->SchemeShardId;
    if (IsResyncStarting(schemeShardId)
        && SchemeShardIdToJournal.at(schemeShardId).ResyncStart->Id == ev->Get()->StartId)
    {
        CancelResyncStart(schemeShardId);
    }
}

void TDdlGateway::CancelResyncStart(ui64 schemeShardId) {
    if (!IsResyncStarting(schemeShardId)) {
        return;
    }
    const auto& start = *SchemeShardIdToJournal.at(schemeShardId).ResyncStart;
    Send(start.Request->Sender, MakeResyncOverloaded().Release(), 0, start.Request->Cookie);
    if (start.Lister) {
        Send(start.Lister, new TEvents::TEvPoison());
    }
    ResumeDdls(schemeShardId);
}

void TDdlGateway::ResumeDdls(ui64 schemeShardId) {
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    const auto heldTxIds = std::move(journal.ResyncStart->HeldTxIds);
    journal.ResyncStart.reset();
    for (const ui64 txId : heldTxIds) {
        if (TxIdToWaitingDdl.contains(txId)) {
            StartRecorder(txId);
        }
    }
    ExecuteDelayedDdls();
}

void TDdlGateway::Handle(TEvReadResyncTxEvents::TPtr& ev) {
    const auto& record = ev->Get()->Record;
    const auto schemeShardId = FindOpenJournal(record.GetDatabase());
    const auto* journal = schemeShardId ? &SchemeShardIdToJournal.at(*schemeShardId) : nullptr;
    const bool isActual = journal
        && journal->Resync
        && journal->Resync->SeqNo == record.GetResyncSeqNo()
        && journal->Resync->NextSeqNo == journal->TxEventLog.GetStartSeqNo();
    if (!isActual) {
        auto response = MakeHolder<TEvResyncTxEventsBatch>();
        response->Record.SetStatus(TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        Send(ev->Sender, response.Release(), 0, ev->Cookie);
        return;
    }
    Register(CreateResyncReader(*schemeShardId, journal->Database, journal->Resync->Objects, {
        .Sender = ev->Sender,
        .Cookie = ev->Cookie,
        .FromIndex = record.GetFromIndex(),
        .MaxBatchBytes = JournalControls.GetSettings().MaxBatchBytes,
    }));
}

}
