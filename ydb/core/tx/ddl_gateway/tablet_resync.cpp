#include "tablet_impl.h"

#include <ydb/core/tx/ddl_gateway/journal/resync_objects.h>

#include <utility>

namespace NKikimr::NDdlGateway {

using namespace NActors;
using NKikimrScheme::TEvTxEventsBatch;
using NSchemeShard::TEvSchemeShard::TEvResyncTxEventsBatch;
using NSchemeShard::TEvSchemeShard::TEvTxEventResyncStarted;

namespace {

constexpr ui64 MaxObjectsPerResync = (1ull << 28) - 1;

THolder<TEvTxEventResyncStarted> MakeResyncOverloaded() {
    auto response = MakeHolder<TEvTxEventResyncStarted>();
    response->Record.SetStatus(TEvTxEventsBatch::STATUS_OVERLOADED);
    return response;
}

}

class TDdlGateway::TTxStartResync final : public NTabletFlatExecutor::TTransactionBase<TDdlGateway> {
public:
    TTxStartResync(TDdlGateway* self, ui64 schemeShardId, TEvStartTxEventResync::TPtr request)
        : TTransactionBase(self)
        , SchemeShardId(schemeShardId)
        , Request(std::move(request))
    {
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        if (Self->GetJournalState(SchemeShardId) != EJournalState::Open) {
            return true;
        }
        Self->CancelResync(SchemeShardId);
        auto& journal = Self->SchemeShardIdToJournal.at(SchemeShardId);
        SeqNo = journal.TxEventLog.StartResync(MaxObjectsPerResync, Request->Get()->Record.GetMinSeqNo());
        journal.Resync = TResync{
            .SeqNo = SeqNo,
            .NextSeqNo = journal.TxEventLog.GetEndSeqNo(),
            .Request = std::move(Request),
            .Lister = {},
            .OverlappingDdls = Self->GetRunningDdls(SchemeShardId),
            .List = {},
        };

        NIceDb::TNiceDb db(txc.DB);
        Self->JournalRepository.SaveLogChanges(db, SchemeShardId, journal.TxEventLog);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Request) {
            ctx.Send(Request->Sender, MakeResyncOverloaded().Release(), 0, Request->Cookie);
            return;
        }
        auto& journal = Self->SchemeShardIdToJournal.at(SchemeShardId);
        if (journal.State == EJournalState::Open && journal.Resync && journal.Resync->SeqNo == SeqNo) {
            journal.Resync->Lister = Self->Register(
                CreateResyncLister(Self->SelfId(), SchemeShardId, journal.Database.GetPath()));
        }
        Self->StartStaleTxEventsCleanup(SchemeShardId, ctx);
    }

private:
    const ui64 SchemeShardId;
    TEvStartTxEventResync::TPtr Request;
    ui64 SeqNo = 0;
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

void TDdlGateway::Handle(TEvStartTxEventResync::TPtr& ev, const TActorContext& ctx) {
    if (const auto schemeShardId = FindOpenJournal(ev->Get()->Record.GetDatabase())) {
        Execute(new TTxStartResync(this, *schemeShardId, std::move(ev)), ctx);
    } else {
        Send(ev->Sender, MakeResyncOverloaded().Release(), 0, ev->Cookie);
    }
}

void TDdlGateway::Handle(TEvDdlJournal::TEvResyncListed::TPtr& ev) {
    const ui64 schemeShardId = ev->Get()->SchemeShardId;
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    if (!journal.Resync || journal.Resync->Lister != ev->Sender) {
        return;
    }
    auto& resync = *journal.Resync;
    resync.Lister = {};
    if (resync.NextSeqNo != journal.TxEventLog.GetStartSeqNo()) {
        return CancelResync(schemeShardId);
    }

    resync.List = std::make_shared<const TResyncList>(
        MakeResyncList(journal.Database.GetPath(), ev->Get()->Objects, resync.OverlappingDdls));
    resync.OverlappingDdls.clear();
    const auto request = std::exchange(resync.Request, {});

    auto response = MakeHolder<TEvTxEventResyncStarted>();
    response->Record.SetStatus(TEvTxEventsBatch::STATUS_OK);
    response->Record.SetResyncSeqNo(resync.SeqNo);
    response->Record.SetNextSeqNo(resync.NextSeqNo);
    response->Record.SetObjectCount(resync.List->size());
    *response->Record.MutableDatabase() = journal.Database;
    Send(request->Sender, response.Release(), 0, request->Cookie);
}

void TDdlGateway::CancelResync(ui64 schemeShardId) {
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    if (!journal.Resync) {
        return;
    }
    if (const auto& request = journal.Resync->Request) {
        Send(request->Sender, MakeResyncOverloaded().Release(), 0, request->Cookie);
    }
    if (journal.Resync->Lister) {
        Send(journal.Resync->Lister, new TEvents::TEvPoison());
    }
    journal.Resync.reset();
}

void TDdlGateway::Handle(TEvReadResyncTxEvents::TPtr& ev) {
    const auto& record = ev->Get()->Record;
    const auto schemeShardId = FindOpenJournal(record.GetDatabase());
    const auto* journal = schemeShardId ? &SchemeShardIdToJournal.at(*schemeShardId) : nullptr;
    const bool isActual = journal
        && journal->Resync
        && journal->Resync->List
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
