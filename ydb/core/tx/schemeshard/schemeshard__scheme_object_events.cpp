#include "schemeshard__scheme_object_events.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/scheme_object_events/sender.h>
#include <ydb/core/sys_view/common/path.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

using namespace NTabletFlatExecutor;

namespace {

constexpr TStringBuf MetadataDirName = ".metadata";

bool IsInsideDirectory(TStringBuf path, TStringBuf directory) {
    return path.SkipPrefix(directory) && (path.empty() || path.StartsWith('/'));
}

using TPublishRequest = NConsole::TEvConsole::TEvPublishDatabaseAlterRequest;
using TPublishResponse = NConsole::TEvConsole::TEvPublishDatabaseAlterResponse;

class TDatabaseSnapshotSender final: public TActorBootstrapped<TDatabaseSnapshotSender> {
    const TActorId Parent;
    THashMap<TPathId, NKikimrConsole::TPublishDatabaseAlterRequest> Pending;
    bool RetryScheduled = false;

    void Publish(const NKikimrConsole::TPublishDatabaseAlterRequest& snapshot) {
        auto request = MakeHolder<TPublishRequest>();
        request->Record.CopyFrom(snapshot);
        Send(MakePipePerNodeCacheID(EPipePerNodeCache::Leader),
            new TEvPipeCache::TEvForward(request.Release(), MakeConsoleID(), false));
        if (!RetryScheduled) {
            RetryScheduled = true;
            Schedule(TDuration::Seconds(5), new TEvents::TEvWakeup());
        }
    }

    void Handle(TPublishRequest::TPtr& ev) {
        if (ev->Sender != Parent) {
            return;
        }
        auto& next = ev->Get()->Record;
        auto& current = Pending[TPathId::FromProto(next.GetDatabaseId())];
        if (current.GetVersion() < next.GetVersion()) {
            current.Swap(&next);
            Publish(current);
        }
    }

    void Handle(TPublishResponse::TPtr& ev) {
        const auto& ack = ev->Get()->Record;
        const auto it = Pending.find(TPathId::FromProto(ack.GetDatabaseId()));
        if (ack.GetAccepted() && it != Pending.end() && it->second.GetVersion() == ack.GetVersion()) {
            Pending.erase(it);
        }
    }

    void Retry() {
        RetryScheduled = false;
        for (const auto& entry : Pending) {
            Publish(entry.second);
        }
    }

public:
    explicit TDatabaseSnapshotSender(const TActorId& parent)
        : Parent(parent)
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TPublishRequest, Handle);
            hFunc(TPublishResponse, Handle);
            sFunc(TEvents::TEvWakeup, Retry);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }
};

THolder<TPublishRequest> MakeDatabaseSnapshot(TSchemeShard* ss, const TPath& path) {
    if (!path.IsResolved() || path.IsDeleted() || path.IsUnderDeleting()
        || !path.Base()->IsDomainRoot() || (ss->IsDomainSchemeShard && path.Base()->IsRoot())
        || !IsDatabaseSnapshotSource(path.PathString()))
    {
        return {};
    }
    const auto& base = *path.Base();
    const auto& domain = *ss->SubDomains.at(base.PathId);
    const auto domainId = ss->GetDomainKey(base.PathId);
    if (domain.DatabaseReplicationOwner || !domainId || !domain.GetVersion()) {
        return {};
    }
    auto request = MakeHolder<TPublishRequest>();
    auto& snapshot = request->Record;
    snapshot.SetDatabase(path.PathString());
    domainId.ToProto(snapshot.MutableDatabaseId());
    if (ss->IsDomainSchemeShard) {
        const auto& limits = domain.GetSchemeLimits();
        NKikimrSchemeObjectEvents::TDatabaseAltered settings;
        settings.SetMaxPaths(limits.MaxPaths);
        settings.SetMaxShards(limits.MaxShards);
        settings.SetMaxShardsInPath(limits.MaxShardsInPath);
        settings.SetMaxChildrenInDir(limits.MaxChildrenInDir);
        settings.SetTablesMetricsLevel(domain.GetTablesMetricsLevel());
        snapshot.SetChange(settings.SerializeAsString());
        snapshot.SetSettingsVersion(domain.GetVersion() + 1);
        NKikimrSchemeObjectEvents::TUserAttributesAltered attributes;
        for (const auto& [key, value] : base.UserAttrs->Attrs) {
            if (!key.StartsWith("__")) {
                auto& item = *attributes.AddAttributes();
                item.SetKey(key);
                item.SetValue(value);
            }
        }
        snapshot.SetAttributes(attributes.SerializeAsString());
        snapshot.SetAttributesVersion(ui64(base.UserAttrs->AlterVersion) + 1);
    }
    if (!ss->IsDomainSchemeShard || base.IsPlainSubDomainRoot()) {
        snapshot.SetGrants(MakeGrantsAltered({}, base.ACL).SerializeAsString());
        snapshot.SetGrantsVersion(ui64(base.ACLVersion) + 1);
        snapshot.SetOwner(MakeOwnerAltered(base.Owner).SerializeAsString());
        snapshot.SetOwnerVersion(ui64(base.DirAlterVersion) + 1);
    }
    snapshot.SetVersion(snapshot.GetSettingsVersion() + snapshot.GetAttributesVersion()
        + snapshot.GetGrantsVersion() + snapshot.GetOwnerVersion());
    return request;
}

}

bool IsDatabaseSnapshotSource(const TString& path) {
    return AppData()->FeatureFlags.GetEnableSchemeObjectEvents()
        && AnyOf(AppData()->ReplicationConfig.GetDatabaseMappings(), [&](const auto& mapping) {
            return mapping.GetSourceDirectory() && mapping.GetSourceDirectory() == ExtractParent(path);
        });
}

bool PublishDatabaseSnapshot(TSchemeShard* ss, TSideEffects& effects, const TPath& path) {
    if (!ss->DatabaseSnapshotSender) {
        return false;
    }
    if (auto request = MakeDatabaseSnapshot(ss, path)) {
        effects.Send(ss->DatabaseSnapshotSender, request.Release());
        return true;
    }
    return !path.DomainInfo()->DatabaseReplicationOwner.empty();
}

NKikimrSchemeOp::TKeyValueStorageConfig MakeStorageConfigForEvent(const TSchemeShard& ss, const TTxState& txState) {
    NKikimrSchemeOp::TKeyValueStorageConfig config;
    if (!txState.Shards.empty()) {
        const auto& shard = ss.ShardInfos.at(txState.Shards.front().Idx);
        for (const auto& channel : shard.BindedChannels) {
            config.AddChannel()->SetPreferredPoolKind(channel.GetStoragePoolKind());
        }
    }
    return config;
}

NKikimrSchemeObjectEvents::TGrantsAltered MakeGrantsAltered(const TString& diffAcl, const TString& acl) {
    NKikimrSchemeObjectEvents::TGrantsAltered change;
    Y_ABORT_UNLESS(change.MutableDiff()->ParseFromString(diffAcl));
    Y_ABORT_UNLESS(change.MutableAcl()->ParseFromString(acl));
    return change;
}

NKikimrSchemeObjectEvents::TOwnerAltered MakeOwnerAltered(const TString& owner) {
    NKikimrSchemeObjectEvents::TOwnerAltered change;
    change.SetOwner(owner);
    return change;
}

NKikimrSchemeObjectEvents::TUserAttributesAltered MakeUserAttributesAltered(const TUserAttributes& previous, const TUserAttributes& current) {
    NKikimrSchemeObjectEvents::TUserAttributesAltered change;
    for (const auto& [key, value] : current.Attrs) {
        auto& attribute = *change.AddAttributes();
        attribute.SetKey(key);
        attribute.SetValue(value);

        const auto it = previous.Attrs.find(key);
        if (it == previous.Attrs.end() || it->second != value) {
            auto& changed = *change.AddChanged();
            changed.SetKey(key);
            changed.SetValue(value);
        }
    }

    for (const auto& item : previous.Attrs) {
        if (!current.Attrs.contains(item.first)) {
            change.AddRemoved(item.first);
        }
    }

    return change;
}

bool TSchemeShard::LoadSchemeObjectEvents(NIceDb::TNiceDb& db, TVector<NSchemeObjectEvents::TOutboxRecord>& records) {
    ui64 nextSeqNo = 0;
    if (!NSchemeObjectEvents::TOutboxDb<Schema>(db).Load(nextSeqNo, records)) {
        return false;
    }

    SchemeObjectEventsOutbox.Init(TabletID(), nextSeqNo);
    return true;
}

void TSchemeShard::StartSchemeObjectEventSender(const TActorContext& ctx, TVector<NSchemeObjectEvents::TOutboxRecord>&& records) {
    if (!AppData()->FeatureFlags.GetEnableSchemeObjectEvents()) {
        return;
    }

    const TString topicPath = NSchemeObjectEvents::MakeEventsTopicPath(CanonizePath(RootPathElements));

    YDB_LOG_NOTICE_CTX(ctx, "Start scheme object event sender",
        {"topic", topicPath},
        {"records", records.size()},
        {"schemeshard", TabletID()},
    );

    for (const auto& record : records) {
        NKikimrSchemeObjectEvents::TEvent event;
        Y_ABORT_UNLESS(event.ParseFromString(record.Body));
        if (event.HasCoordinationNodeCreated()) {
            PendingCoordinationNodeCreates.insert(record.SeqNo);
        } else if (event.HasResourcePoolCreated()) {
            PendingResourcePoolCreates.emplace(record.SeqNo, TPathId::FromProto(event.GetEntity().GetPath().GetPathId()));
        }
    }
    SchemeObjectEventSender = Register(NSchemeObjectEvents::CreateEventSender(SelfId(), TabletID(), topicPath, std::move(records)));
    if (AppData()->ReplicationConfig.DatabaseMappingsSize()) {
        DatabaseSnapshotSender = Register(new TDatabaseSnapshotSender(SelfId()));
        for (const auto& entry : SubDomains) {
            if (auto request = MakeDatabaseSnapshot(this, TPath::Init(entry.first, this))) {
                ctx.Send(DatabaseSnapshotSender, request.Release());
            }
        }
    }
}

bool TSchemeShard::AreSchemeObjectEventsEnabledFor(const TPath& path) {
    return bool(GetSchemeObjectEventTopic(path));
}

NSchemeObjectEvents::TEventTopicIdentity TSchemeShard::GetSchemeObjectEventTopic(const TPath& path) {
    if (!SchemeObjectEventSender || !AppData()->FeatureFlags.GetEnableSchemeObjectEvents()) {
        return {};
    }

    const TString database = CanonizePath(RootPathElements);
    const TString pathString = path.PathString();
    if (path.IsResolved() && (path->IsReplication() || path->IsTransfer())) {
        using TMapping = NKikimrReplication::TReplicationDefaults::TNestedJobMapping;
        const auto kind = path->IsTransfer() ? TMapping::TRANSFER : TMapping::ASYNC_REPLICATION;
        bool selected = false;
        for (const auto& mapping : AppData()->ReplicationConfig.GetNestedJobMappings()) {
            if (mapping.GetDestinationPath() == pathString) {
                return {};
            }
            if (mapping.GetKind() == kind && mapping.GetSourcePath() == pathString
                && !mapping.GetSourceEndpoint().empty() && !mapping.GetDestinationPath().empty())
            {
                selected = true;
            }
        }
        if (!selected) {
            return {};
        }
    }
    if (IsInsideDirectory(pathString, TStringBuilder() << database << "/" << MetadataDirName)
        || IsInsideDirectory(pathString, TStringBuilder() << database << "/" << NSysView::SysPathName))
    {
        return {};
    }
    return GetSchemeObjectEventTopic();
}

NSchemeObjectEvents::TEventTopicIdentity TSchemeShard::GetSchemeObjectEventTopic() {
    const TPath topic = TPath::Resolve(NSchemeObjectEvents::MakeEventsTopicPath(CanonizePath(RootPathElements)), this);
    if (!topic.IsResolved() || topic.IsDeleted() || topic.IsUnderDeleting() || !topic.Base()->IsPQGroup()) {
        return {};
    }
    return {GetDomainKey(topic.Base()), topic.Base()->PathId};
}

struct TSchemeShard::TTxRemoveDeliveredSchemeObjectEvents: public TTransactionBase<TSchemeShard> {
    const TVector<ui64> SeqNos;
    const bool Rejected;

    TTxRemoveDeliveredSchemeObjectEvents(TSelf* self, TVector<ui64>&& seqNos, bool rejected)
        : TBase(self)
        , SeqNos(std::move(seqNos))
        , Rejected(rejected)
    {}

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        NSchemeObjectEvents::TOutboxDb<Schema> outbox(db);
        if (Rejected) {
            outbox.RejectRecords(SeqNos);
        } else {
            outbox.RemoveRecords(SeqNos);
        }
        return true;
    }

    void Complete(const TActorContext&) override {
        if (Rejected) {
            return;
        }
        for (const auto seqNo : SeqNos) {
            Self->PendingCoordinationNodeCreates.erase(seqNo);
            Self->PendingResourcePoolCreates.erase(seqNo);
        }
    }
};

NTabletFlatExecutor::ITransaction* TSchemeShard::CreateTxRemoveDeliveredSchemeObjectEvents(TVector<ui64>&& seqNos, bool rejected) {
    return new TTxRemoveDeliveredSchemeObjectEvents(this, std::move(seqNos), rejected);
}

void TSchemeShard::Handle(NSchemeObjectEvents::TEvSchemeObjectEvents::TEvCheckNodePublished::TPtr& ev, const TActorContext& ctx) {
    const auto pathId = TPathId::FromProto(ev->Get()->Record);
    const auto path = PathsById.find(pathId);
    if (path == PathsById.end() || !path->second->IsCreateFinished() || path->second->Dropped()
        || !SchemeObjectEventSender || !AppData()->FeatureFlags.GetEnableSchemeObjectEvents())
    {
        return;
    }
    if (path->second->IsResourcePool()) {
        for (const auto& record : PendingResourcePoolCreates) {
            if (record.second == pathId) {
                return;
            }
        }
    } else if (path->second->IsKesus() && KesusInfos.contains(pathId)) {
        const auto& node = KesusInfos.at(pathId);
        if (!node->CreationEventSeqNo || PendingCoordinationNodeCreates.contains(node->CreationEventSeqNo)
            || !node->CreationEventTopic || node->CreationEventTopic != GetSchemeObjectEventTopic().Topic)
        {
            return;
        }
    } else {
        return;
    }
    auto response = MakeHolder<NSchemeObjectEvents::TEvSchemeObjectEvents::TEvNodePublished>();
    pathId.ToProto(response->Record);
    ctx.Send(ev->Sender, response.Release());
}

void TSchemeShard::Handle(NSchemeObjectEvents::TEvSchemeObjectEvents::TEvDelivered::TPtr& ev, const TActorContext& ctx) {
    if (ev->Sender == SchemeObjectEventSender) {
        Execute(CreateTxRemoveDeliveredSchemeObjectEvents(std::move(ev->Get()->SeqNos), ev->Get()->Rejected), ctx);
    }
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
