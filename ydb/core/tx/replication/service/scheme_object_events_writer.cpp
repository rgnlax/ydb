#include "scheme_object_events_writer.h"
#include "service.h"
#include "worker.h"

#include <ydb/core/tx/replication/ydb_proxy/topic_message.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_SERVICE

namespace NKikimr::NReplication::NService {

class TSchemeObjectEventsWriter: public TActor<TSchemeObjectEventsWriter> {
    NActors::NStructuredLog::TStructuredMessage GetLogPrefix() const {
        return YDB_LOG_CREATE_MESSAGE(
            {"actorClassName", "SchemeObjectEventsWriter"},
            {"actorActivityType", ActorActivityType()},
            {"selfId", SelfId()});
    }

    void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
        Worker = ev->Sender;
        YDB_LOG_DEBUG("Handshake",
            {"worker", Worker});

        Send(Worker, new TEvWorker::TEvHandshake());
    }

    void Handle(TEvWorker::TEvData::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        Records = std::move(ev->Get()->Records);
        Next = 0;
        ReportNext();
    }

    void ReportNext() {
        if (Next < Records.size()) {
            return Report();
        }

        Records.clear();
        if (Terminating) {
            return Leave();
        }

        Send(Worker, new TEvWorker::TEvPoll());
    }

    void Report() {
        const auto& record = Records.at(Next);
        auto ev = MakeHolder<TEvService::TEvSchemeObjectEventReport>();
        ev->Record.SetOffset(record.GetOffset());
        ev->Record.SetEvent(record.GetData());

        Send(Worker, ev.Release());
        Schedule(ReportRetryInterval, new TEvents::TEvWakeup(record.GetOffset()));
    }

    void Handle(TEvService::TEvSchemeObjectEventResult::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        if (Next >= Records.size() || ev->Get()->Record.GetOffset() != Records.at(Next).GetOffset()) {
            return;
        }

        ++Next;
        ReportNext();
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (Next < Records.size() && ev->Get()->Tag == Records.at(Next).GetOffset()) {
            Report();
        }
    }

    void Handle(TEvWorker::TEvTerminateWriter::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        Terminating = true;
        if (Records.empty()) {
            Leave();
        }
    }

    void Leave() {
        YDB_LOG_INFO("Leave");

        Send(Worker, new TEvWorker::TEvGone(TEvWorker::TEvGone::DONE));
        PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_LOCAL_TABLE_WRITER;
    }

    TSchemeObjectEventsWriter()
        : TActor(&TThis::StateWork)
    {
    }

    STFUNC(StateWork) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorStateFunc", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvWorker::TEvHandshake, Handle);
            hFunc(TEvWorker::TEvData, Handle);
            hFunc(TEvWorker::TEvTerminateWriter, Handle);
            hFunc(TEvService::TEvSchemeObjectEventResult, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    static constexpr TDuration ReportRetryInterval = TDuration::Seconds(10);

    TActorId Worker;
    TVector<TTopicMessage> Records;
    size_t Next = 0;
    bool Terminating = false;

}; // TSchemeObjectEventsWriter

IActor* CreateSchemeObjectEventsWriter() {
    return new TSchemeObjectEventsWriter();
}

}
