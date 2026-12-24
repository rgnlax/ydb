#include "tablet_impl.h"

#include <ydb/core/tx/ddl_gateway/journal/resync_objects.h>

namespace NKikimr::NDdlGateway {

using namespace NActors;
using NKikimrScheme::TEvTxEventsBatch;
using NSchemeShard::TEvSchemeShard::TEvResyncTxEventsBatch;
using NSchemeShard::TEvSchemeShard::TEvTxEventResyncStarted;

namespace {

constexpr ui64 MaxTableIndexes = 20;
constexpr ui64 MaxTableStreams = 5;
constexpr ui64 MaxObjectsPerPath = 2 * (1 + MaxTableIndexes + 2 * MaxTableStreams);

THolder<TEvTxEventResyncStarted> MakeResyncOverloaded() {
    auto response = MakeHolder<TEvTxEventResyncStarted>();
    response->Record.SetStatus(TEvTxEventsBatch::STATUS_OVERLOADED);
    return response;
}

}

class TDdlGateway::TTxStartResync final : public NTabletFlatExecutor::TTransactionBase<TDdlGateway> {
public:
    TTxStartResync(TDdlGateway* self, TEvDdlJournal::TEvResyncListed::TPtr ev)
        : TTransactionBase(self)
        , Event(std::move(ev))
    {
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        const ui64 schemeShardId = Event->Get()->SchemeShardId;
        auto& journal = Self->SchemeShardIdToJournal.at(schemeShardId);
        if (!journal.ResyncStart || journal.ResyncStart->Lister != Event->Sender) {
            return true;
        }

        auto list = std::make_shared<const TResyncList>(MakeResyncList(
            Event->Get()->Objects, journal.ResyncStart->RecordedChanges, Self->GetRunningDdls(schemeShardId)));
        NIceDb::TNiceDb db(txc.DB);
        const ui64 resyncSeqNo = journal.TxEventLog.StartResync(
            (list->size() + 1) * MaxObjectsPerPath, journal.ResyncStart->Request->Get()->Record.GetMinSeqNo());
        journal.Resync = TResync{resyncSeqNo, journal.TxEventLog.GetEndSeqNo(), std::move(list)};
        Self->JournalRepository.SaveLogChanges(db, schemeShardId, journal.TxEventLog);

        Request = std::move(journal.ResyncStart->Request);
        journal.ResyncStart.reset();
        Response = MakeHolder<TEvTxEventResyncStarted>();
        Response->Record.SetStatus(TEvTxEventsBatch::STATUS_OK);
        Response->Record.SetResyncSeqNo(journal.Resync->SeqNo);
        Response->Record.SetNextSeqNo(journal.Resync->NextSeqNo);
        Response->Record.SetObjectCount(journal.Resync->List->size());
        *Response->Record.MutableDatabase() = journal.Database;
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Response) {
            ctx.Send(Request->Sender, Response.Release(), 0, Request->Cookie);
            Self->StartStaleTxEventsCleanup(Event->Get()->SchemeShardId, ctx);
        }
    }

private:
    const TEvDdlJournal::TEvResyncListed::TPtr Event;
    TEvStartTxEventResync::TPtr Request;
    THolder<TEvTxEventResyncStarted> Response;
};

TVector<NKikimrDdlGateway::TDdlIntent> TDdlGateway::GetRunningDdls(ui64 schemeShardId) const {
    TVector<NKikimrDdlGateway::TDdlIntent> runningDdls;
    for (const auto& [_, recorder] : TxIdToRecorder) {
        if (recorder.SchemeShardId == schemeShardId && !recorder.IsRecorded) {
            runningDdls.push_back(recorder.SavedIntent);
        }
    }
    return runningDdls;
}

void TDdlGateway::Handle(TEvStartTxEventResync::TPtr& ev) {
    const auto schemeShardId = FindOpenJournal(ev->Get()->Record.GetDatabase());
    if (!schemeShardId) {
        Send(ev->Sender, MakeResyncOverloaded().Release(), 0, ev->Cookie);
        return;
    }
    CancelResyncStart(*schemeShardId);

    auto& journal = SchemeShardIdToJournal.at(*schemeShardId);
    auto& start = journal.ResyncStart.emplace();
    start.Request = std::move(ev);
    start.Lister = Register(CreateResyncLister(SelfId(), *schemeShardId, journal.Database.GetPath()));
}

void TDdlGateway::Handle(TEvDdlJournal::TEvResyncListed::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxStartResync(this, std::move(ev)), ctx);
}

void TDdlGateway::CancelResyncStart(ui64 schemeShardId) {
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    if (!journal.ResyncStart) {
        return;
    }
    const auto& start = *journal.ResyncStart;
    Send(start.Request->Sender, MakeResyncOverloaded().Release(), 0, start.Request->Cookie);
    Send(start.Lister, new TEvents::TEvPoison());
    journal.ResyncStart.reset();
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
    Register(CreateResyncReader(*schemeShardId, journal->Database, journal->Resync->List, {
        .Sender = ev->Sender,
        .Cookie = ev->Cookie,
        .FromIndex = record.GetFromIndex(),
        .MaxBatchBytes = JournalControls.GetSettings().MaxBatchBytes,
    }));
}

}
