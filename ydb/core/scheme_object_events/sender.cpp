#include "sender.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/protos/msgbus_pq.pb.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/map.h>

namespace NKikimr::NSchemeObjectEvents {

namespace {

using namespace NPQ;
using TNavigate = NSchemeCache::TSchemeCacheNavigate;

constexpr ui32 EventsPartitionId = 0;
constexpr size_t MaxRecordsPerWrite = 100;
constexpr TDuration RetryInterval = TDuration::Seconds(1);

class TEventSender: public TActorBootstrapped<TEventSender> {
public:
    TEventSender(const TActorId& owner, ui64 producerId, const TString& topicPath, TVector<TOutboxRecord> records,
        TPathId waitForNode, TEventTopicIdentity expectedTopic)
        : Owner(owner)
        , ProducerId(producerId)
        , SourceId(ToString(producerId))
        , TopicPath(topicPath)
        , WaitForNode(waitForNode)
        , ExpectedTopic(expectedTopic)
    {
        Enqueue(records);
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
        Resolve();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeObjectEvents::TEvEnqueue, Handle);
            hFunc(TEvSchemeObjectEvents::TEvNodePublished, Handle);
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvPartitionWriter::TEvInitResult, Handle);
            IgnoreFunc(TEvPartitionWriter::TEvWriteAccepted);
            hFunc(TEvPartitionWriter::TEvWriteResponse, Handle);
            hFunc(TEvPartitionWriter::TEvDisconnected, Handle);
            sFunc(TEvents::TEvWakeup, Resolve);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    void Enqueue(TVector<TOutboxRecord>& records) {
        for (auto& record : records) {
            if (record.Rejected) {
                continue;
            }
            // The classifier publisher verifies the identity of its entire batch.
            // Tablet outboxes instead store an independent destination on each row.
            if (ExpectedTopic && record.Destination == TEventTopicIdentity{}) {
                record.Destination = ExpectedTopic;
            }
            Pending.emplace(record.SeqNo, std::move(record));
        }
    }

    void Handle(TEvSchemeObjectEvents::TEvEnqueue::TPtr& ev) {
        Enqueue(ev->Get()->Records);

        if (WriterReady && !Writing) {
            Write();
        } else if (!Writer && !Resolving && !RetryScheduled) {
            Resolve();
        }
    }

    void Handle(TEvSchemeObjectEvents::TEvNodePublished::TPtr& ev) {
        if (WaitForNode && TPathId::FromProto(ev->Get()->Record) == WaitForNode) {
            WaitForNode = {};
            Resolve();
        }
    }

    void CheckDependency() {
        auto check = MakeHolder<TEvSchemeObjectEvents::TEvCheckNodePublished>();
        WaitForNode.ToProto(check->Record);
        Send(MakePipePerNodeCacheID(EPipePerNodeCache::Leader),
            new TEvPipeCache::TEvForward(check.Release(), WaitForNode.OwnerId, false));
        RetryScheduled = true;
        Schedule(RetryInterval, new TEvents::TEvWakeup());
    }

    void RejectPrefix() {
        const auto destination = Pending.begin()->second.Destination;
        TVector<ui64> rejected;
        while (!Pending.empty() && Pending.begin()->second.Destination == destination) {
            rejected.push_back(Pending.begin()->first);
            Pending.erase(Pending.begin());
        }
        LOG_ERROR_S(*TlsActivationContext, NKikimrServices::CHANGE_EXCHANGE,
            "Quarantined scheme object events of producer " << ProducerId
            << " for unverified or replaced topic " << destination.Topic << " in " << destination.Domain
            << ", first seqNo " << rejected.front() << ", last seqNo " << rejected.back());
        Send(Owner, new TEvSchemeObjectEvents::TEvDelivered(std::move(rejected), true));
    }

    void Resolve() {
        RetryScheduled = false;
        if (Writer || Resolving) {
            return;
        }
        // A legacy row has no evidence of which incarnation it was meant for.
        while (!Pending.empty() && !Pending.begin()->second.Destination) {
            RejectPrefix();
        }
        if (Pending.empty()) {
            return;
        }
        WriterTopic = Pending.begin()->second.Destination;

        auto request = MakeHolder<TNavigate>();
        auto& entry = request->ResultSet.emplace_back();
        entry.Path = SplitPath(TopicPath);
        entry.RequestType = TNavigate::TEntry::ERequestType::ByPath;
        entry.Operation = TNavigate::OpTopic;
        entry.ShowPrivatePath = true;
        entry.SyncVersion = true;

        Resolving = true;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        Resolving = false;

        const auto& result = ev->Get()->Request;
        if (!result || result->ResultSet.size() != 1) {
            return Retry("unexpected navigate result");
        }

        const auto& entry = result->ResultSet.front();
        if (entry.Status != TNavigate::EStatus::Ok || entry.Kind != TNavigate::KindTopic || !entry.PQGroupInfo) {
            return Retry(TStringBuilder() << "events topic is not available, status: " << static_cast<int>(entry.Status));
        }

        if (!entry.DomainInfo || !entry.DomainInfo->DomainKey || !entry.TableId.PathId) {
            return Retry("events topic identity is not available");
        }
        if (Pending.begin()->second.Destination != WriterTopic) {
            return Resolve();
        }
        if (WriterTopic != TEventTopicIdentity{entry.DomainInfo->DomainKey, entry.TableId.PathId}
            || (ExpectedTopic && ExpectedTopic != WriterTopic))
        {
            if (ExpectedTopic) {
                Send(Owner, new TEvSchemeObjectEvents::TEvTopicReplaced());
                return PassAway();
            }
            RejectPrefix();
            return Resolve();
        }
        if (WaitForNode) {
            return CheckDependency();
        }

        for (const auto& partition : entry.PQGroupInfo->Description.GetPartitions()) {
            if (partition.GetPartitionId() == EventsPartitionId) {
                PartitionTabletId = partition.GetTabletId();
                return CreateWriter();
            }
        }

        Retry("events topic has no partition 0");
    }

    void CreateWriter() {
        auto opts = TPartitionWriterOpts()
            .WithSourceId(SourceId);
        Writer = RegisterWithSameMailbox(CreatePartitionWriter(SelfId(), PartitionTabletId, EventsPartitionId, opts));
    }

    void Handle(TEvPartitionWriter::TEvInitResult::TPtr& ev) {
        if (ev->Sender != Writer) {
            return;
        }
        const auto& result = *ev->Get();
        if (!result.IsSuccess()) {
            return Reconnect();
        }

        MaxSeqNo = result.GetResult().SourceIdInfo.GetSeqNo();
        WriterReady = true;
        Write();
    }

    void Write() {
        TVector<ui64> alreadyWritten;
        while (!Pending.empty() && Pending.begin()->second.Destination == WriterTopic && Pending.begin()->first <= MaxSeqNo) {
            alreadyWritten.push_back(Pending.begin()->first);
            Pending.erase(Pending.begin());
        }

        if (!alreadyWritten.empty()) {
            Send(Owner, new TEvSchemeObjectEvents::TEvDelivered(std::move(alreadyWritten)));
        }

        if (Pending.empty()) {
            return;
        }
        if (Pending.begin()->second.Destination != WriterTopic) {
            CloseWriter();
            return Resolve();
        }

        auto ev = MakeHolder<TEvPartitionWriter::TEvWriteRequest>();
        auto& request = *ev->Record.MutablePartitionRequest();
        request.SetCookie(++Cookie);

        InFlight.clear();
        const auto now = TInstant::Now().MilliSeconds();
        for (auto it = Pending.begin(); it != Pending.end() && InFlight.size() < MaxRecordsPerWrite; ++it) {
            if (it->second.Destination != WriterTopic) {
                break;
            }
            NKikimrPQClient::TDataChunk data;
            data.SetCodec(0);
            data.SetData(it->second.Body);

            auto& cmd = *request.AddCmdWrite();
            cmd.SetSourceId(NSourceIdEncoding::EncodeSimple(SourceId));
            cmd.SetSeqNo(it->first);
            cmd.SetCreateTimeMS(now);
            cmd.SetIgnoreQuotaDeadline(true);
            cmd.SetData(data.SerializeAsString());

            InFlight.push_back(it->first);
        }

        Writing = true;
        Send(Writer, ev.Release());
    }

    void Handle(TEvPartitionWriter::TEvWriteResponse::TPtr& ev) {
        if (ev->Sender != Writer || !Writing) {
            return;
        }
        Writing = false;

        const auto& result = *ev->Get();
        if (!result.IsSuccess()) {
            return Reconnect();
        }

        const auto& response = result.Record.GetPartitionResponse();
        if (response.GetCookie() != Cookie || response.CmdWriteResultSize() != InFlight.size()) {
            return Reconnect();
        }

        for (ui32 i = 0; i < InFlight.size(); ++i) {
            if (static_cast<ui64>(response.GetCmdWriteResult(i).GetSeqNo()) != InFlight.at(i)) {
                return Reconnect();
            }
        }

        for (const ui64 seqNo : InFlight) {
            MaxSeqNo = Max(MaxSeqNo, seqNo);
            Pending.erase(seqNo);
        }

        Send(Owner, new TEvSchemeObjectEvents::TEvDelivered(std::move(InFlight)));
        InFlight.clear();

        Write();
    }

    void Handle(TEvPartitionWriter::TEvDisconnected::TPtr& ev) {
        if (ev->Sender == Writer) {
            Reconnect();
        }
    }

    void Reconnect() {
        CloseWriter();
        Retry("events writer disconnected");
    }

    void Retry(const TString& reason) {
        LOG_INFO_S(*TlsActivationContext, NKikimrServices::CHANGE_EXCHANGE,
            "Scheme object events sender of producer " << ProducerId << " retries: " << reason);

        if (!RetryScheduled) {
            RetryScheduled = true;
            Schedule(RetryInterval, new TEvents::TEvWakeup());
        }
    }

    void CloseWriter() {
        if (Writer) {
            Send(Writer, new TEvents::TEvPoison());
            Writer = {};
        }
        WriterReady = false;
        Writing = false;
        InFlight.clear();
    }

    void PassAway() override {
        CloseWriter();
        TActorBootstrapped::PassAway();
    }

private:
    const TActorId Owner;
    const ui64 ProducerId;
    const TString SourceId;
    const TString TopicPath;
    TPathId WaitForNode;
    const TEventTopicIdentity ExpectedTopic;
    TEventTopicIdentity WriterTopic;

    TMap<ui64, TOutboxRecord> Pending;
    TVector<ui64> InFlight;
    ui64 MaxSeqNo = 0;
    ui64 Cookie = 0;
    ui64 PartitionTabletId = 0;
    TActorId Writer;
    bool WriterReady = false;
    bool Writing = false;
    bool Resolving = false;
    bool RetryScheduled = false;
};

}

IActor* CreateEventSender(const TActorId& owner, ui64 producerId, const TString& topicPath, TVector<TOutboxRecord> records,
    TPathId waitForNode, TEventTopicIdentity expectedTopic)
{
    return new TEventSender(owner, producerId, topicPath, std::move(records), waitForNode, expectedTopic);
}

}
