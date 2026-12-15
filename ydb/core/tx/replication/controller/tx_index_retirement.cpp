#include "controller_impl.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme_object_events/events.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <library/cpp/json/json_reader.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NReplication::NController {

namespace {

using namespace NSchemeShard;
using TRetirementKey = std::pair<ui64, TString>;

struct TIndexMember {
    ui64 Id;
    TString Stream;
    TRowVersion Created;
    TPathId DstPathId;
    ui64 BuildingIndexPathId;
};

class TIndexRetirement: public TActorBootstrapped<TIndexRetirement> {
    const TActorId Parent;
    const TActorId Proxy;
    const TRetirementKey Key;
    const TPathId Owner;
    const TString Source;
    const TString Destination;
    const TPathId Table;
    const TString Stream;
    const TRowVersion Created;
    const TString Index;
    const TVector<TIndexMember> Members;

    TRowVersion Cutoff = TRowVersion::Min();
    ui64 Request = 0;
    ui64 TxId = 0;
    TActorId PipeCache;

    void Reply(const TString& error = {}, bool prepare = false) {
        auto event = MakeHolder<TEvPrivate::TEvIndexRetired>();
        event->Key = Key;
        event->Cutoff = Cutoff;
        event->Error = error;
        event->Prepare = prepare;
        for (const auto& member : Members) {
            event->TargetIds.push_back(member.Id);
            event->WasBuilding |= member.BuildingIndexPathId != 0;
        }
        Send(Parent, event.Release());
        if (prepare) {
            ++Request;
        } else {
            PassAway();
        }
    }

    void Retry() {
        Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup(++Request));
    }

    void Poll() {
        if (!Cutoff.Step) {
            Send(Proxy, new TEvYdbProxy::TEvDescribeTableRequest(Source, {}), 0, ++Request);
        } else if (Members.front().BuildingIndexPathId) {
            ++Request;
            PipeCache = MakePipePerNodeCacheID(false);
            Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvDescribeScheme(Table), Table.OwnerId));
        } else {
            Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId, 0, ++Request);
        }
        Schedule(TDuration::Seconds(15), new TEvents::TEvWakeup(Request));
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag == Request || (!ev->Get()->Tag && ev->Sender == Parent)) {
            Poll();
        }
    }

    bool Matches(const NJson::TJsonValue& receipt) {
        const auto& streams = receipt["streams"];
        const TRowVersion cutoff(receipt["step"].GetUInteger(), receipt["tx"].GetUInteger());
        if (receipt["name"].GetString() != Index || !receipt["index"].GetUInteger()
            || receipt["base"].GetUInteger() != Created.TxId || cutoff <= Created || !cutoff.TxId
            || !streams.IsMap() || streams.GetMap().size() != Members.size())
        {
            return false;
        }
        for (const auto& member : Members) {
            if (streams[member.Stream].GetUInteger() != member.Created.TxId || cutoff <= member.Created) {
                return false;
            }
        }
        Cutoff = cutoff;
        return true;
    }

    void Handle(TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
        if (ev->Cookie != Request || Cutoff.Step) {
            return;
        }
        const auto& result = ev->Get()->Result;
        if (result.IsSuccess()) {
            const auto feeds = result.GetTableDescription().GetChangefeedDescriptions();
            for (const auto& feed : feeds) {
                if (TStringBuf(feed.GetName()) != Stream) {
                    continue;
                }
                for (const auto& [key, value] : feed.GetAttributes()) {
                    NJson::TJsonValue receipt;
                    if (TStringBuf(key).StartsWith(NSchemeObjectEvents::RetiredIndexAttribute)
                        && NJson::ReadJsonTree(TStringBuf(value), &receipt) && receipt.IsMap() && Matches(receipt))
                    {
                        return Reply({}, true);
                    }
                }
            }
        }
        Retry();
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        PipeCache = ev->Get()->Services.LeaderPipeCache;
        TxId = ev->Get()->TxId;
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(TxId, Table.OwnerId);
        auto& tx = *request->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTableIndex);
        tx.SetInternal(true);
        tx.SetWorkingDir(Destination);
        Owner.ToProto(tx.MutableExpectedReplicationOwnerPathId());
        tx.MutableAlterTableIndex()->SetName(Index);
        tx.MutableAlterTableIndex()->SetState(NKikimrSchemeOp::EIndexStateNotReady);
        for (const auto& member : Members) {
            auto* guard = tx.AddApplyIf();
            guard->SetPathOwnerId(member.DstPathId.OwnerId);
            guard->SetPathId(member.DstPathId.LocalPathId);
        }
        Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), Table.OwnerId, true));
    }

    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        const auto& result = ev->Get()->Record;
        if (result.GetTxId() != TxId) {
            return;
        }
        if (result.GetStatus() == NKikimrScheme::StatusPreconditionFailed
            || result.GetStatus() == NKikimrScheme::StatusInvalidParameter
            || result.GetStatus() == NKikimrScheme::StatusAccessDenied
            || result.GetStatus() == NKikimrScheme::StatusPathDoesNotExist)
        {
            return Reply(TStringBuilder() << "Cannot retire replica index " << Key.second << ": " << result.GetReason());
        }
        if (result.GetStatus() == NKikimrScheme::StatusAlreadyExists) {
            Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvDescribeScheme(Table), Table.OwnerId));
            return;
        }
        if (result.GetStatus() != NKikimrScheme::StatusAccepted) {
            return Retry();
        }
        Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvNotifyTxCompletion(TxId), Table.OwnerId));
    }

    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev) {
        if (ev->Get()->Record.GetTxId() == TxId) {
            Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvDescribeScheme(Table), Table.OwnerId));
        }
    }

    void Handle(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto& result = ev->Get()->GetRecord();
        const auto& table = result.GetPathDescription().GetTable();
        if (result.GetStatus() != NKikimrScheme::StatusSuccess
            || TPathId::FromProto(table.GetReplicationConfig().GetOwnerPathId()) != Owner
            || !AnyOf(table.GetTableIndexes(), [&](const auto& index) {
                if (index.GetName() != Index) {
                    return false;
                }
                if (const auto building = Members.front().BuildingIndexPathId) {
                    return index.GetLocalPathId() == building && index.GetPathOwnerId() == Table.OwnerId
                        && (index.GetState() == NKikimrSchemeOp::EIndexStateWriteOnly
                            || index.GetState() == NKikimrSchemeOp::EIndexStateNotReady);
                }
                return index.GetState() == NKikimrSchemeOp::EIndexStateNotReady;
            }))
        {
            return Retry();
        }

        Reply();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTableResponse, Handle);
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
            hFunc(TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
            hFunc(TEvSchemeShard::TEvNotifyTxCompletionResult, Handle);
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            sFunc(TEvPipeCache::TEvDeliveryProblem, Retry);
            hFunc(TEvents::TEvWakeup, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void PassAway() override {
        if (PipeCache) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(Table.OwnerId));
        }
        TActorBootstrapped<TIndexRetirement>::PassAway();
    }

public:
    TIndexRetirement(TActorId parent, const TReplication& replication, const TReplication::ITarget& base,
            const TRetirementKey& key, TVector<TIndexMember> members)
        : Parent(parent)
        , Proxy(replication.GetYdbProxy())
        , Key(key)
        , Owner(replication.GetPathId())
        , Source(base.GetSrcPath())
        , Destination(base.GetDstPath())
        , Table(base.GetDstPathId())
        , Stream(base.GetStreamName())
        , Created(*base.GetStreamCreatedAt())
        , Index(SplitPath(key.second).back())
        , Members(std::move(members))
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        Poll();
    }
};

}

void TController::RetireIndexTarget(ui64 rid, TReplication::ITarget& target, NIceDb::TNiceDb& db,
        TVector<TActorId>& stopped)
{
    target.SetDstState(TReplication::EDstState::Removing);
    target.SetStreamState(TReplication::EStreamState::Removed);
    const auto actor = IndexReadyActors.find(std::make_pair(rid, target.GetId()));
    if (actor != IndexReadyActors.end()) {
        stopped.push_back(actor->second);
        IndexReadyActors.erase(actor);
    }
    db.Table<Schema::Targets>().Key(rid, target.GetId()).Update(
        NIceDb::TUpdate<Schema::Targets::DstState>(target.GetDstState())
    );
    db.Table<Schema::SrcStreams>().Key(rid, target.GetId()).Update(
        NIceDb::TUpdate<Schema::SrcStreams::State>(target.GetStreamState())
    );

    for (const auto wid : target.GetWorkers()) {
        const TWorkerId id(rid, target.GetId(), wid);
        WorkersWithHeartbeat.erase(id);
        PendingHeartbeats.erase(id);
        BootQueue.erase(id);
        for (auto it = WorkersByHeartbeat.begin(); it != WorkersByHeartbeat.end();) {
            it->second.erase(id);
            if (it->second.empty()) {
                it = WorkersByHeartbeat.erase(it);
            } else {
                ++it;
            }
        }
    }
}

bool TController::FailUnsafeIndexDrain(NIceDb::TNiceDb& db, TReplication& replication) {
    if (replication.GetDesiredState() != TReplication::EState::Done || replication.GetState() != TReplication::EState::Ready) {
        return false;
    }

    const auto rid = replication.GetId();
    for (const auto& [key, cutoff] : PendingIndexReplacements) {
        if (key.first != rid) {
            continue;
        }
        if (replication.DrainsGlobalWrites()) {
            if (cutoff.Step < replication.GetDoneDrainStep()) {
                continue;
            }
        } else if (const auto* barrier = SchemaBarriers.FindPtr(key); barrier && barrier->IsInProgress()
            && barrier->Schema.HasReplacedIndex() && cutoff == TRowVersion::FromProto(barrier->Schema.GetVersion()))
        {
            continue;
        }

        replication.SetState(TReplication::EState::Error, TStringBuilder()
            << "Cannot finish replication: index replacement " << cutoff << " on target " << key.second
            << " is outside the FORCE DONE boundary " << replication.GetDoneDrainStep()
            << ". The replica is incomplete. Drop the replication and create a fresh replica before switching over.");
        DeferredAlters.erase(rid);
        db.Table<Schema::Replications>().Key(rid).Update(
            NIceDb::TUpdate<Schema::Replications::DeferredAlter>(false),
            NIceDb::TUpdate<Schema::Replications::State>(replication.GetState()),
            NIceDb::TUpdate<Schema::Replications::Issue>(replication.GetIssue()));
        return true;
    }
    return false;
}

void TController::ProgressIndexRetirements(const TActorContext& ctx) {
    THashSet<ui64> pending;
    for (const auto& [key, barrier] : SchemaBarriers) {
        if (barrier.IsInProgress() && !ReplicationsWithSourceOffsetMismatch.contains(key.first)) {
            pending.insert(key.first);
        }
    }

    for (const auto rid : DeferredAlters) {
        const auto replication = Find(rid);
        if (replication && replication->DrainsGlobalWrites() && !ReplicationsWithSourceOffsetMismatch.contains(rid)
            && (HasPendingGlobalWrites(*replication) || AnyOf(PendingIndexReplacements, [rid](const auto& item) {
                return item.first.first == rid;
            })))
        {
            pending.insert(rid);
        }
    }

    THashSet<TRetirementKey> active;
    for (const auto rid : pending) {
        const auto replication = Find(rid);
        if (!replication || replication->GetState() != TReplication::EState::Ready
            || replication->GetConfig().GetConsistencySettings().GetLevelCase() != NKikimrReplication::TConsistencySettings::kGlobal)
        {
            continue;
        }

        THashMap<TString, TVector<const TReplication::ITarget*>> groups;
        for (const auto* target : replication->GetTargets()) {
            if (target->GetKind() == TReplication::ETargetKind::IndexTable
                && target->GetDstState() != TReplication::EDstState::Removing)
            {
                groups[target->GetSrcIndexPath()].push_back(target);
            }
        }
        if (!replication->GetYdbProxy() && (replication->DrainsGlobalWrites() || !groups.empty())) {
            replication->ResolveGlobalDrainSource(ctx);
            if (!replication->GetYdbProxy()) {
                continue;
            }
        }
        for (const auto& [path, targets] : groups) {
            const TRetirementKey key(rid, path);
            const auto* base = replication->FindBaseTableTarget(*targets.front());
            if (!base || !base->GetStreamCreatedAt() || !base->GetStreamCreatedAt()->TxId || !base->GetDstPathId()) {
                continue;
            }

            TVector<TIndexMember> members;
            for (const auto* target : targets) {
                const auto created = target->GetStreamCreatedAt();
                const auto* build = IndexBuilds.FindPtr(std::make_pair(rid, target->GetId()));
                if (target->GetDstState() != TReplication::EDstState::Ready || !target->GetDstPathId()
                    || target->GetStreamState() != TReplication::EStreamState::Ready || !created || !created->TxId
                    || (build && (build->GetPhase() == NKikimrReplication::TIndexBuildState::MAKING_READY
                        || IsCancelledIndexBuild(*build))))
                {
                    break;
                }
                const bool building = build && build->GetPhase() != NKikimrReplication::TIndexBuildState::READY;
                const ui64 buildingIndex = building ? build->GetDstIndexPathId() : 0;
                if ((building && !buildingIndex) || (!members.empty() && members.front().BuildingIndexPathId != buildingIndex)) {
                    break;
                }
                members.push_back({target->GetId(), target->GetStreamName(), *created, target->GetDstPathId(), buildingIndex});
            }
            if (members.size() != targets.size()) {
                continue;
            }

            active.insert(key);
            if (!IndexRetirements.contains(key) && !CommittingTxId && !CatalogCommit.HasWriteTxId()) {
                IndexRetirements[key] = ctx.Register(new TIndexRetirement(ctx.SelfID, *replication, *base, key, std::move(members)));
            }
        }
    }

    for (auto it = IndexRetirements.begin(); it != IndexRetirements.end();) {
        if (!active.contains(it->first)) {
            ctx.Send(it->second, new TEvents::TEvPoison());
            IndexRetirements.erase(it++);
        } else {
            ++it;
        }
    }
}

class TController::TTxIndexRetired: public TTxBase {
    TEvPrivate::TEvIndexRetired::TPtr Event;
    TReplication::TPtr Replication;
    TVector<TActorId> Stopped;
    bool Prepared = false;

public:
    TTxIndexRetired(TController* self, TEvPrivate::TEvIndexRetired::TPtr& ev)
        : TTxBase("TxIndexRetired", self)
        , Event(ev)
    {}

    TTxType GetTxType() const override {
        return TXTYPE_SCHEMA_CHANGE_REPORT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto& result = *Event->Get();
        const auto& [rid, path] = result.Key;
        const auto actor = Self->IndexRetirements.find(result.Key);
        if (actor == Self->IndexRetirements.end() || actor->second != Event->Sender) {
            return true;
        }

        Self->IndexRetirements.erase(actor);
        auto replication = Self->Find(rid);
        if (!replication || replication->GetState() != TReplication::EState::Ready
            || Self->CommittingTxId || Self->CatalogCommit.HasWriteTxId())
        {
            return true;
        }

        TVector<TReplication::ITarget*> members;
        for (auto* target : replication->GetTargets()) {
            if (target->GetKind() != TReplication::ETargetKind::IndexTable
                || target->GetDstState() == TReplication::EDstState::Removing || target->GetSrcIndexPath() != path)
            {
                continue;
            }

            const auto* build = Self->IndexBuilds.FindPtr(std::make_pair(rid, target->GetId()));
            const auto* base = replication->FindBaseTableTarget(*target);
            if (!base || ::Find(result.TargetIds, target->GetId()) == result.TargetIds.end()
                || target->GetDstState() != TReplication::EDstState::Ready
                || (build && (build->GetPhase() == NKikimrReplication::TIndexBuildState::MAKING_READY
                    || IsCancelledIndexBuild(*build)
                    || (result.WasBuilding && build->GetPhase() == NKikimrReplication::TIndexBuildState::READY)))
                || AnyOf(Self->IndexCommits, [&](const auto& item) {
                    return item.second == std::make_pair(rid, target->GetId());
                }))
            {
                return true;
            }
            const auto* barrier = Self->SchemaBarriers.FindPtr(std::make_pair(rid, base->GetId()));
            if (barrier && barrier->IsInProgress() && barrier->Schema.HasReplacedIndex()
                && barrier->Schema.GetReplacedIndex() == SplitPath(path).back()
                && TRowVersion::FromProto(barrier->Schema.GetVersion()) != result.Cutoff)
            {
                return true;
            }
            members.push_back(target);
        }

        if (members.empty() || members.size() != result.TargetIds.size()) {
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        const auto* base = replication->FindBaseTableTarget(*members.front());
        const auto key = std::make_pair(rid, base->GetId());
        if (result.Prepare) {
            auto& cutoff = Self->PendingIndexReplacements.try_emplace(key, TRowVersion::Min()).first->second;
            if (cutoff < result.Cutoff) {
                cutoff = result.Cutoff;
                db.Table<Schema::Targets>().Key(rid, key.second).Update(
                    NIceDb::TUpdate<Schema::Targets::IndexRetirementStep>(cutoff.Step),
                    NIceDb::TUpdate<Schema::Targets::IndexRetirementTxId>(cutoff.TxId));
            }
            if (!Self->FailUnsafeIndexDrain(db, *replication)) {
                Self->IndexRetirements[result.Key] = Event->Sender;
                Prepared = true;
            }
            return true;
        }

        Replication = replication;
        if (result.Error) {
            auto* target = members.front();
            target->SetDstState(TReplication::EDstState::Error);
            target->SetIssue(result.Error);
            Self->SetReplicationError(*Replication, *target);
            db.Table<Schema::Targets>().Key(rid, target->GetId()).Update(
                NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
                NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue()));
            db.Table<Schema::Replications>().Key(rid).Update(
                NIceDb::TUpdate<Schema::Replications::State>(Replication->GetState()),
                NIceDb::TUpdate<Schema::Replications::Issue>(Replication->GetIssue()));
            return true;
        }
        for (auto* target : members) {
            Self->RetireIndexTarget(rid, *target, db, Stopped);
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Prepared) {
            ctx.Send(Event->Sender, new TEvents::TEvWakeup());
            return;
        }
        if (Event->Get()->Prepare) {
            ctx.Send(Event->Sender, new TEvents::TEvPoison());
        }
        for (const auto& actor : Stopped) {
            ctx.Send(actor, new TEvents::TEvPoison());
        }
        if (Replication) {
            Replication->Progress(ctx);
            if (Event->Get()->Error) {
                return;
            }
            Self->RunTxHeartbeat(ctx);
            Self->RunTxIndexBuild(ctx);
        }
        Self->ProgressChecksumsAndAlters(ctx);
    }
};

void TController::Handle(TEvPrivate::TEvIndexRetired::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxIndexRetired(this, ev), ctx);
}

}
