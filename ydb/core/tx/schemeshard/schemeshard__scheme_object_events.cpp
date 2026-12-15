#include "schemeshard__scheme_object_events.h"

#include <ydb/core/base/path.h>
#include <ydb/core/scheme_object_events/sender.h>
#include <ydb/core/sys_view/common/path.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

using namespace NTabletFlatExecutor;

namespace {

constexpr TStringBuf MetadataDirName = ".metadata";

bool IsInsideDirectory(TStringBuf path, TStringBuf directory) {
    return path.SkipPrefix(directory) && (path.empty() || path.StartsWith('/'));
}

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
}

bool TSchemeShard::AreSchemeObjectEventsEnabledFor(const TPath& path) {
    if (!SchemeObjectEventSender || !AppData()->FeatureFlags.GetEnableSchemeObjectEvents()) {
        return false;
    }

    const TString database = CanonizePath(RootPathElements);
    const TString pathString = path.PathString();
    if (IsInsideDirectory(pathString, TStringBuilder() << database << "/" << MetadataDirName)
        || IsInsideDirectory(pathString, TStringBuilder() << database << "/" << NSysView::SysPathName))
    {
        return false;
    }

    const TPath topic = TPath::Resolve(NSchemeObjectEvents::MakeEventsTopicPath(database), this);
    return topic.IsResolved()
        && !topic.IsDeleted()
        && !topic.IsUnderDeleting()
        && topic.Base()->IsPQGroup();
}

struct TSchemeShard::TTxRemoveDeliveredSchemeObjectEvents: public TTransactionBase<TSchemeShard> {
    const TVector<ui64> SeqNos;

    TTxRemoveDeliveredSchemeObjectEvents(TSelf* self, TVector<ui64>&& seqNos)
        : TBase(self)
        , SeqNos(std::move(seqNos))
    {}

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        NSchemeObjectEvents::TOutboxDb<Schema>(db).RemoveRecords(SeqNos);
        return true;
    }

    void Complete(const TActorContext&) override {
        for (const auto seqNo : SeqNos) {
            Self->PendingCoordinationNodeCreates.erase(seqNo);
            Self->PendingResourcePoolCreates.erase(seqNo);
        }
    }
};

NTabletFlatExecutor::ITransaction* TSchemeShard::CreateTxRemoveDeliveredSchemeObjectEvents(TVector<ui64>&& seqNos) {
    return new TTxRemoveDeliveredSchemeObjectEvents(this, std::move(seqNos));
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
        const auto seqNo = KesusInfos.at(pathId)->CreationEventSeqNo;
        if (!seqNo || PendingCoordinationNodeCreates.contains(seqNo)) {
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
    Execute(CreateTxRemoveDeliveredSchemeObjectEvents(std::move(ev->Get()->SeqNos)), ctx);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
