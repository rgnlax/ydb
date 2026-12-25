#include "topic_writer.h"

#include <ydb/core/base/events.h>
#include <ydb/core/base/path.h>
#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/async/task_group.h>
#include <ydb/library/actors/async/timeout.h>
#include <ydb/library/actors/async/wait_for_event.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/string/builder.h>

#include <algorithm>
#include <optional>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NPQ::TEvPartitionWriter;

struct TEvTopicWriter {
    enum EEv {
        EvWrite = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
        EvWriteResult,
        EvFindLastEvent,
        EvLastEvent,
    };

    struct TEvWrite : public NActors::TEventLocal<TEvWrite, EvWrite> {
        TEvWrite(ui64 seqNo, TString data, TDuration timeout)
            : SeqNo(seqNo)
            , Data(std::move(data))
            , Timeout(timeout)
        {
        }

        const ui64 SeqNo;
        TString Data;
        const TDuration Timeout;
    };

    struct TEvWriteResult : public NActors::TEventLocal<TEvWriteResult, EvWriteResult> {
        explicit TEvWriteResult(ITopicWriter::TWriteResult result)
            : Result(std::move(result))
        {
        }

        ITopicWriter::TWriteResult Result;
    };

    struct TEvFindLastEvent : public NActors::TEventLocal<TEvFindLastEvent, EvFindLastEvent> {
        explicit TEvFindLastEvent(TDuration timeout)
            : Timeout(timeout)
        {
        }

        const TDuration Timeout;
    };

    struct TEvLastEvent : public NActors::TEventLocal<TEvLastEvent, EvLastEvent> {
        explicit TEvLastEvent(ITopicWriter::TLastEventResult result)
            : Result(std::move(result))
        {
        }

        ITopicWriter::TLastEventResult Result;
    };
};

struct TTopicPartition {
    ui64 TabletId = 0;
    ui32 PartitionId = 0;
};

class TTopicWriterActor final : public NActors::TActor<TTopicWriterActor> {
    using TWriteResult = ITopicWriter::TWriteResult;

public:
    static constexpr char ActorName[] = "REPLICATION_SCHEME_EVENTS_TOPIC_WRITER";

    explicit TTopicWriterActor(TTopicWriterSettings settings)
        : TActor(&TThis::StateWork)
        , Settings(std::move(settings))
        , SourceId(NPQ::NSourceIdEncoding::EncodeSimple(Settings.ProducerId))
    {
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTopicWriter::TEvWrite, Handle);
            hFunc(TEvTopicWriter::TEvFindLastEvent, Handle);
            hFunc(TEvPartitionWriter::TEvDisconnected, Handle);
            sFunc(NActors::TEvents::TEvPoison, PassAway);
        }
    }

    void Handle(TEvTopicWriter::TEvWrite::TPtr ev) {
        const auto result = co_await WriteWithTimeout(ev->Get()->SeqNo, ev->Get()->Data, ev->Get()->Timeout);
        if (!std::holds_alternative<TOk>(result)) {
            ClosePartitionWriter();
        }
        Send(ev->Sender, new TEvTopicWriter::TEvWriteResult(result), 0, ev->Cookie);
    }

    void Handle(TEvTopicWriter::TEvFindLastEvent::TPtr ev) {
        const auto result = co_await FindLastEvent(ev->Get()->Timeout);
        if (!std::holds_alternative<TLastTopicEvent>(result)) {
            ClosePartitionWriter();
        }
        Send(ev->Sender, new TEvTopicWriter::TEvLastEvent(result), 0, ev->Cookie);
    }

    void Handle(TEvPartitionWriter::TEvDisconnected::TPtr& ev) {
        if (ev->Sender == PartitionWriter) {
            ClosePartitionWriter();
        }
    }

    NActors::async<TWriteResult> WriteWithTimeout(ui64 seqNo, TString data, TDuration timeout) {
        auto result = co_await NActors::WithTimeout(timeout, WriteMessage(seqNo, std::move(data)));
        if (!result) {
            co_return TTimeout{TStringBuilder() << "The topic has not confirmed the write in " << timeout};
        }
        co_return std::move(*result);
    }

    NActors::async<ITopicWriter::TLastEventResult> FindLastEvent(TDuration timeout) {
        const auto opened = co_await NActors::WithTimeout(timeout, EnsurePartitionWriter());
        if (!opened) {
            co_return TTimeout{TStringBuilder() << "The topic has not been opened in " << timeout};
        }
        if (const auto* error = std::get_if<TError>(&*opened)) {
            co_return *error;
        }
        co_return LastEvent;
    }

    NActors::async<TWriteResult> EnsurePartitionWriter() {
        if (PartitionWriter) {
            co_return TOk{};
        }
        co_return co_await OpenPartitionWriter();
    }

    NActors::async<TWriteResult> WriteMessage(ui64 seqNo, TString data) {
        auto opened = co_await EnsurePartitionWriter();
        if (!std::holds_alternative<TOk>(opened)) {
            co_return opened;
        }
        if (seqNo <= LastEvent.SeqNo) {
            co_return TOk{};
        }

        Send(PartitionWriter, MakeWriteRequest(seqNo, std::move(data)).Release());
        const auto reply = co_await WaitForPartitionWriter<TEvPartitionWriter::TEvWriteResponse>();
        if (!reply) {
            co_return MakeDisconnected();
        }
        if (!reply->Get()->IsSuccess()) {
            co_return TError{Ydb::StatusIds::UNAVAILABLE, reply->Get()->GetError().Reason};
        }
        LastEvent = {seqNo, NActors::TActivationContext::Now()};
        co_return TOk{};
    }

    NActors::async<TWriteResult> OpenPartitionWriter() {
        const auto partition = co_await FindSinglePartition();
        if (!partition) {
            co_return TError{
                Ydb::StatusIds::UNAVAILABLE,
                TStringBuilder() << "Topic " << Settings.TopicPath << " must exist and have exactly one partition",
            };
        }

        PartitionWriter = RegisterWithSameMailbox(NPQ::CreatePartitionWriter(
            SelfId(),
            partition->TabletId,
            partition->PartitionId,
            NPQ::TPartitionWriterOpts()
                .WithSourceId(Settings.ProducerId)
                .WithDatabase(Settings.Database)
                .WithTopicPath(Settings.TopicPath)));

        const auto reply = co_await WaitForPartitionWriter<TEvPartitionWriter::TEvInitResult>();
        if (!reply) {
            co_return MakeDisconnected();
        }
        if (!reply->Get()->IsSuccess()) {
            co_return TError{Ydb::StatusIds::UNAVAILABLE, reply->Get()->GetError().Reason};
        }
        const auto& written = reply->Get()->GetResult().SourceIdInfo;
        LastEvent = {
            static_cast<ui64>(std::max<i64>(0, written.GetSeqNo())),
            TInstant::MilliSeconds(std::max<i64>(0, written.GetWriteTimestampMS())),
        };
        co_return TOk{};
    }

    NActors::async<std::optional<TTopicPartition>> FindSinglePartition() {
        using TNavigate = NSchemeCache::TSchemeCacheNavigate;

        auto navigate = MakeHolder<TNavigate>();
        auto& request = navigate->ResultSet.emplace_back();
        request.Path = SplitPath(Settings.TopicPath);
        request.Operation = TNavigate::OpTopic;
        request.ShowPrivatePath = true;
        request.SyncVersion = true;

        const auto reply = co_await NActors::ActorRequest<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(
            MakeSchemeCacheID(),
            new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()));

        const auto& entry = reply->Get()->Request->ResultSet.at(0);
        if (entry.Status != TNavigate::EStatus::Ok || !entry.PQGroupInfo) {
            co_return std::nullopt;
        }
        const auto& description = entry.PQGroupInfo->Description;
        if (description.PartitionsSize() != 1) {
            co_return std::nullopt;
        }
        co_return TTopicPartition{
            .TabletId = description.GetPartitions(0).GetTabletId(),
            .PartitionId = description.GetPartitions(0).GetPartitionId(),
        };
    }

    template <typename TEvent>
    NActors::async<typename TEvent::TPtr> WaitForPartitionWriterEvent() {
        for (;;) {
            auto ev = co_await NActors::ActorWaitForEvent<TEvent>(0);
            if (ev->Sender == PartitionWriter) {
                co_return ev;
            }
        }
    }

    template <typename TEvent>
    NActors::async<typename TEvent::TPtr> WaitForPartitionWriter() {
        using TPtr = typename TEvent::TPtr;
        co_return co_await NActors::WithTaskGroup<TPtr>(
            [this](NActors::TTaskGroup<TPtr>& group) -> NActors::async<TPtr> {
                group.Add([this]() -> NActors::async<TPtr> {
                    co_return co_await WaitForPartitionWriterEvent<TEvent>();
                });
                group.Add([this]() -> NActors::async<TPtr> {
                    co_await WaitForPartitionWriterEvent<TEvPartitionWriter::TEvDisconnected>();
                    co_return TPtr();
                });
                co_return co_await group.Next();
            });
    }

    TError MakeDisconnected() const {
        return {
            Ydb::StatusIds::UNAVAILABLE,
            TStringBuilder() << "Lost connection to topic " << Settings.TopicPath,
        };
    }

    THolder<TEvPartitionWriter::TEvWriteRequest> MakeWriteRequest(ui64 seqNo, TString data) {
        NKikimrPQClient::TDataChunk chunk;
        chunk.SetCodec(0);
        chunk.SetData(std::move(data));

        auto request = MakeHolder<TEvPartitionWriter::TEvWriteRequest>(++WriteCookie);
        auto& write = *request->Record.MutablePartitionRequest()->AddCmdWrite();
        write.SetSourceId(SourceId);
        write.SetSeqNo(seqNo);
        write.SetData(chunk.SerializeAsString());
        write.SetCreateTimeMS(NActors::TActivationContext::Now().MilliSeconds());
        write.SetUncompressedSize(chunk.GetData().size());
        write.SetIgnoreQuotaDeadline(true);
        return request;
    }

    void ClosePartitionWriter() {
        if (PartitionWriter) {
            Send(PartitionWriter, new NActors::TEvents::TEvPoison());
            PartitionWriter = {};
        }
    }

    void PassAway() override {
        ClosePartitionWriter();
        TActor::PassAway();
    }

    const TTopicWriterSettings Settings;
    const TString SourceId;
    NActors::TActorId PartitionWriter;
    TLastTopicEvent LastEvent;
    ui64 WriteCookie = 0;
};

}

TTopicWriterClient::TTopicWriterClient(NActors::TActorId writerActor)
    : WriterActor(writerActor)
{
}

NActors::async<ITopicWriter::TWriteResult> TTopicWriterClient::Write(ui64 seqNo, TString data, TDuration timeout) const {
    auto reply = co_await NActors::ActorRequest<TEvTopicWriter::TEvWriteResult>(
        WriterActor,
        new TEvTopicWriter::TEvWrite(seqNo, std::move(data), timeout));
    co_return std::move(reply->Get()->Result);
}

NActors::async<ITopicWriter::TLastEventResult> TTopicWriterClient::FindLastEvent(TDuration timeout) const {
    auto reply = co_await NActors::ActorRequest<TEvTopicWriter::TEvLastEvent>(
        WriterActor,
        new TEvTopicWriter::TEvFindLastEvent(timeout));
    co_return std::move(reply->Get()->Result);
}

NActors::IActor* CreateTopicWriterActor(TTopicWriterSettings settings) {
    return new TTopicWriterActor(std::move(settings));
}

}
