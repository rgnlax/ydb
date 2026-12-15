#include "scheme_events.h"
#include "fetcher.h"
#include "manager.h"

#include <ydb/core/base/path.h>
#include <ydb/core/scheme_object_events/events.h>
#include <ydb/core/scheme_object_events/sender.h>
#include <ydb/library/query_actor/query_actor.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/random/random.h>

namespace NKikimr::NWorkloadManager {

TString GetClassifierOutboxPath() {
    return TResourcePoolClassifierConfig::GetBehaviour()->GetStorageTablePath() + "_events";
}

TString GetClassifierProgressPath() {
    return TResourcePoolClassifierConfig::GetBehaviour()->GetStorageTablePath() + "_progress";
}

TString GetClassifierPoolDrainsPath() {
    return TResourcePoolClassifierConfig::GetBehaviour()->GetStorageTablePath() + "_pool_drains";
}

TString GetClassifierOwnersPath() {
    return TResourcePoolClassifierConfig::GetBehaviour()->GetStorageTablePath() + "_owners";
}

namespace {

using namespace NSchemeObjectEvents;
using TActivity = NMetadata::NModifications::IOperationsManager::EActivityType;
using TStage = NMetadata::NModifications::TModificationStage;
using NMetadata::NInternal::TYDBType;
using NMetadata::NInternal::TYDBValue;

NKikimrSchemeObjectEvents::TEvent MakeClassifierEvent(const TString& database, const TResourcePoolClassifierConfig& object,
    TActivity activity)
{
    NKikimrSchemeObjectEvents::TEvent event;
    NSchemeObjectEvents::FillEntity(*event.MutableEntity(), TPathKey{object.GetEventDomain(), database});
    if (activity == TActivity::Drop) {
        event.MutableResourcePoolClassifierDropped()->SetName(object.GetName());
        return event;
    }

    auto fill = [&](auto& change) {
        change.SetName(object.GetName());
        const auto& settings = object.GetClassifierSettings();
        auto& payload = *change.MutableSettings();
        payload.SetRank(settings.Rank);
        if (settings.ResourcePool) {
            payload.SetResourcePool(*settings.ResourcePool);
        }
        if (settings.MemberName) {
            payload.SetMemberName(*settings.MemberName);
        }
        if (settings.HasAppName) {
            payload.SetAppName(*settings.HasAppName);
        }
        if (settings.HasFullScan) {
            payload.SetFullScan(settings.HasFullScan->Pattern);
        }
        if (settings.HasPath) {
            payload.SetPath(settings.HasPath->Pattern);
        }
        if (settings.HasStream) {
            payload.SetStream(*settings.HasStream);
        }
        if (settings.Action == NResourcePool::EClassifierAction::Reject) {
            payload.SetReject(true);
        }
    };
    if (activity == TActivity::Create) {
        fill(*event.MutableResourcePoolClassifierCreated());
    } else {
        fill(*event.MutableResourcePoolClassifierAltered());
    }
    return event;
}

struct TEvOutboxBatch: TEventLocal<TEvOutboxBatch, EventSpaceBegin(TEvents::ES_PRIVATE)> {
    TString Database;
    ui64 Producer = 0;
    TEventTopicIdentity Topic;
    TPathId Pool;
    TVector<TOutboxRecord> Records;
};

class TOutboxQuery: public TQueryBase {
public:
    explicit TOutboxQuery(const TString& database = {}, ui64 delivered = 0)
        : TQueryBase(NKikimrServices::METADATA_PROVIDER, {}, {}, true)
        , Database(database)
        , Delivered(delivered)
    {}

private:
    void OnRunQuery() override {
        const auto& table = GetClassifierOutboxPath();
        if (Delivered) {
            NYdb::TParamsBuilder params;
            params.AddParam("$database").Utf8(Database).Build();
            params.AddParam("$delivered").Uint64(Delivered).Build();
            RunDataQuery(TStringBuilder() << "DECLARE $database AS Utf8; DECLARE $delivered AS Uint64;"
                << " DELETE FROM `" << table << "` WHERE database = $database AND seq_no > 0ul AND seq_no <= $delivered;",
                &params, TTxControl::BeginAndCommitTx(), TDuration::Seconds(5));
        } else {
            NYdb::TParamsBuilder params;
            params.AddParam("$cursor").Utf8(Database).Build();
            RunDataQuery(TStringBuilder() << "DECLARE $cursor AS Utf8;"
                << " SELECT database, seq_no, producer, body FROM `" << table
                << "` WHERE database > $cursor AND seq_no > 0ul ORDER BY database, seq_no LIMIT 100;",
                &params, TTxControl::BeginAndCommitTx(), TDuration::Seconds(5));
        }
    }

    void OnQueryResult() override {
        if (Delivered) {
            return Finish();
        }
        if (ResultSets.size() != 1) {
            return Finish(Ydb::StatusIds::INTERNAL_ERROR, "Missing classifier outbox result");
        }

        NYdb::TResultSetParser rows(ResultSets.front());
        while (rows.TryNextRow()) {
            const TString database(rows.ColumnParser("database").GetOptionalUtf8().value_or(""));
            if (Batch->Database && Batch->Database != database) {
                break;
            }
            const auto producer = rows.ColumnParser("producer").GetOptionalUint64().value_or(0);
            const auto seqNo = rows.ColumnParser("seq_no").GetOptionalUint64().value_or(0);
            Batch->Database = database;
            NKikimrSchemeObjectEvents::TClassifierPublication item;
            if (!database || !producer || !seqNo || (Batch->Producer && producer != Batch->Producer)
                || !item.ParseFromString(rows.ColumnParser("body").GetOptionalString().value_or(""))
                || !item.HasTopic() || !item.GetEvent().GetEntity().GetPath().HasPathId()
                || item.GetEvent().GetEntity().GetPath().GetPath() != database)
            {
                return Finish(Ydb::StatusIds::INTERNAL_ERROR, "Malformed classifier outbox row");
            }
            auto& event = *item.MutableEvent();
            const TEventTopicIdentity topic{TPathId::FromProto(event.GetEntity().GetPath().GetPathId()), TPathId::FromProto(item.GetTopic())};
            const auto pool = item.HasPool() ? TPathId::FromProto(item.GetPool()) : TPathId{};
            if (!topic.Domain || !topic.Topic || (item.HasPool() && !pool)) {
                return Finish(Ydb::StatusIds::INTERNAL_ERROR, "Missing classifier publication identity");
            }
            if (!Batch->Records.empty() && (Batch->Topic != topic || Batch->Pool != pool)) {
                break;
            }
            Batch->Topic = topic;
            Batch->Pool = pool;
            Batch->Producer = producer;
            event.SetProducerId(producer);
            event.SetSeqNo(seqNo);
            event.SetVersion(seqNo);
            Batch->Records.push_back({seqNo, event.SerializeAsString()});
        }
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        if (status != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR_COMP(NKikimrServices::METADATA_PROVIDER, "Classifier outbox query failed",
                {"status", status}, {"issues", issues.ToOneLineString()});
            Batch->Records.clear();
        }
        Send(Owner, Batch.Release());
    }

    const TString Database;
    const ui64 Delivered;
    THolder<TEvOutboxBatch> Batch = MakeHolder<TEvOutboxBatch>();
};

struct TEvPoolDrainResult: TEventLocal<TEvPoolDrainResult, EventSpaceBegin(TEvents::ES_PRIVATE) + 1> {
    bool Pending = false;
    TString Error;
};

class TPoolDrainQuery: public TQueryBase {
public:
    TPoolDrainQuery(const TString& database, const TString& databaseId, const TString& poolId)
        : TQueryBase(NKikimrServices::METADATA_PROVIDER, {}, {}, true)
        , DatabasePath(database)
        , DatabaseId(databaseId)
        , PoolId(poolId)
    {}

private:
    void OnRunQuery() override {
        NYdb::TParamsBuilder params;
        params.AddParam("$database").Utf8(DatabasePath).Build();
        params.AddParam("$database_id").Utf8(DatabaseId).Build();
        params.AddParam("$pool").Utf8(PoolId).Build();
        RunDataQuery(TStringBuilder()
            << "DECLARE $database AS Utf8; DECLARE $database_id AS Utf8; DECLARE $pool AS Utf8;"
            << " SELECT name FROM `" << TResourcePoolClassifierConfig::GetBehaviour()->GetStorageTablePath()
            << "` WHERE database = $database_id AND JSON_VALUE(config, '$.resource_pool' RETURNING Utf8) = $pool LIMIT 1;"
            << " SELECT seq_no FROM `" << GetClassifierOutboxPath()
            << "` WHERE database = $database AND seq_no IN (SELECT seq_no FROM `" << GetClassifierPoolDrainsPath()
            << "` WHERE database = $database_id AND pool = $pool);",
            &params, TTxControl::BeginAndCommitTx(), TDuration::Seconds(5));
    }

    void OnQueryResult() override {
        if (ResultSets.size() != 2) {
            return Finish(Ydb::StatusIds::INTERNAL_ERROR, "Missing classifier publication result");
        }
        if (ResultSets[0].RowsCount()) {
            return Finish(Ydb::StatusIds::PRECONDITION_FAILED, "A classifier still references the resource pool");
        }
        Result->Pending = ResultSets[1].RowsCount() != 0;
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        if (status != Ydb::StatusIds::SUCCESS) {
            Result->Error = TStringBuilder() << "Cannot verify classifier publication before dropping pool " << PoolId
                << ": " << issues.ToOneLineString();
        }
        Send(Owner, Result.Release());
    }

    const TString DatabasePath;
    const TString DatabaseId;
    const TString PoolId;
    THolder<TEvPoolDrainResult> Result = MakeHolder<TEvPoolDrainResult>();
};

class TPoolDrainBarrier: public TActorBootstrapped<TPoolDrainBarrier> {
public:
    TPoolDrainBarrier(const TString& database, const TString& databaseId, const TString& poolId,
        std::function<void(const TString&)> callback)
        : Database(CanonizePath(database))
        , DatabaseId(databaseId)
        , PoolId(poolId)
        , Callback(std::move(callback))
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        Schedule(TDuration::Seconds(30), new TEvents::TEvWakeup(1));
        Check();
    }

private:
    STRICT_STFUNC(StateWork,
        hFunc(TEvPoolDrainResult, Handle);
        hFunc(TEvents::TEvWakeup, Handle);
    )

    void Check() {
        Register(new TPoolDrainQuery(Database, DatabaseId, PoolId));
    }

    void Handle(TEvPoolDrainResult::TPtr& ev) {
        if (ev->Get()->Pending && !ev->Get()->Error) {
            Schedule(TDuration::MilliSeconds(250), new TEvents::TEvWakeup());
            return;
        }
        Callback(ev->Get()->Error);
        PassAway();
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (!ev->Get()->Tag) {
            return Check();
        }
        Callback(TStringBuilder() << "Timed out waiting for classifier publication before dropping pool " << PoolId);
        PassAway();
    }

    const TString Database;
    const TString DatabaseId;
    const TString PoolId;
    const std::function<void(const TString&)> Callback;
};

class TClassifierPublisher: public TActorBootstrapped<TClassifierPublisher> {
public:
    void Bootstrap() {
        Become(&TThis::StateWork);
        if (NMetadata::NProvider::TServiceOperator::IsEnabled()) {
            Send(NMetadata::NProvider::MakeServiceId(SelfId().NodeId()),
                new NMetadata::NProvider::TEvAskSnapshot(std::make_shared<TResourcePoolClassifierSnapshotsFetcher>()));
        } else {
            PassAway();
        }
    }

private:
    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            sFunc(NMetadata::NProvider::TEvRefreshSubscriberData, PollOutbox);
            sFunc(TEvents::TEvWakeup, PollOutbox);
            hFunc(TEvOutboxBatch, Handle);
            hFunc(TEvSchemeObjectEvents::TEvDelivered, Handle);
            hFunc(TEvSchemeObjectEvents::TEvTopicReplaced, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void PollOutbox() {
        const auto now = TActivationContext::Now();
        if (Scan && now >= ScanDeadline) {
            Scan = {};
        }
        for (auto it = Deliveries.begin(); it != Deliveries.end();) {
            if (it->second.Deadline <= now) {
                if (!it->second.Confirming) {
                    Send(it->first, new TEvents::TEvPoison());
                }
                Deliveries.erase(it++);
            } else {
                ++it;
            }
        }
        ReadOutbox();
        Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
    }

    void ReadOutbox() {
        if (!Scan && Deliveries.size() < MaxSenders) {
            Scan = Register(new TOutboxQuery(Cursor));
            ScanDeadline = TActivationContext::Now() + DeliveryTimeout;
        }
    }

    void Handle(TEvOutboxBatch::TPtr& ev) {
        if (ev->Sender != Scan) {
            if (Deliveries.erase(ev->Sender)) {
                ReadOutbox();
            }
            return;
        }
        Scan = {};
        auto& batch = *ev->Get();
        Cursor = batch.Database;
        if (!Cursor) {
            return;
        }
        const bool busy = AnyOf(Deliveries, [&](const auto& entry) { return entry.second.Database == Cursor; });
        if (!busy && !batch.Records.empty()) {
            const auto lastSeqNo = batch.Records.back().SeqNo;
            const auto sender = Register(CreateEventSender(SelfId(), batch.Producer, MakeEventsTopicPath(Cursor),
                std::move(batch.Records), batch.Pool, batch.Topic));
            Deliveries.emplace(sender, TDelivery{Cursor, lastSeqNo, TActivationContext::Now() + DeliveryTimeout});
        }
        ReadOutbox();
    }

    void Handle(TEvSchemeObjectEvents::TEvDelivered::TPtr& ev) {
        const auto& delivered = ev->Get()->SeqNos;
        const auto* pending = Deliveries.FindPtr(ev->Sender);
        if (pending && !delivered.empty() && delivered.back() == pending->LastSeqNo) {
            ConfirmBatch(ev->Sender);
        }
    }

    void Handle(TEvSchemeObjectEvents::TEvTopicReplaced::TPtr& ev) {
        if (const auto* pending = Deliveries.FindPtr(ev->Sender)) {
            YDB_LOG_WARN_COMP(NKikimrServices::METADATA_PROVIDER, "Obsolete classifier outbox destination",
                {"database", pending->Database}, {"lastSeqNo", pending->LastSeqNo});
            ConfirmBatch(ev->Sender);
        }
    }

    void ConfirmBatch(const TActorId& sender) {
        Send(sender, new TEvents::TEvPoison());
        const auto pending = Deliveries.at(sender);
        Deliveries.erase(sender);
        const auto query = Register(new TOutboxQuery(pending.Database, pending.LastSeqNo));
        Deliveries.emplace(query, TDelivery{pending.Database, pending.LastSeqNo, TActivationContext::Now() + DeliveryTimeout, true});
    }

    void PassAway() override {
        for (const auto& entry : Deliveries) {
            if (!entry.second.Confirming) {
                Send(entry.first, new TEvents::TEvPoison());
            }
        }
        TActorBootstrapped<TClassifierPublisher>::PassAway();
    }

    struct TDelivery {
        TString Database;
        ui64 LastSeqNo;
        TInstant Deadline;
        bool Confirming = false;
    };
    static constexpr size_t MaxSenders = 4;
    static constexpr auto DeliveryTimeout = TDuration::Seconds(10);
    THashMap<TActorId, TDelivery> Deliveries;
    TActorId Scan;
    TInstant ScanDeadline;
    TString Cursor;
};

}

std::vector<TStage::TPtr> TResourcePoolClassifierManager::GetPreconditions(
    const std::vector<TResourcePoolClassifierConfig>& objects, const TInternalModificationContext& context) const
{
    if (!AppData()->FeatureFlags.GetEnableSchemeObjectEvents()) {
        return {};
    }
    std::vector<TStage::TPtr> stages;
    const auto database = CanonizePath(context.GetExternalData().GetDatabase());
    const auto outbox = GetClassifierOutboxPath();
    for (const auto& object : objects) {
        if (object.IsReplay()) {
            continue;
        }
        Ydb::Table::ExecuteDataQueryRequest request;
        TStringBuilder sql;
        sql << "DECLARE $database_id AS Utf8; DECLARE $name AS Utf8;";
        auto addParam = [&](const TString& key, Ydb::Type::PrimitiveTypeId type, Ydb::Value value) {
            auto& param = (*request.mutable_parameters())[key];
            *param.mutable_type() = TYDBType::Primitive(type);
            *param.mutable_value() = std::move(value);
        };
        addParam("$database_id", Ydb::Type::UTF8, TYDBValue::Utf8(object.GetDatabase()));
        addParam("$name", Ydb::Type::UTF8, TYDBValue::Utf8(object.GetName()));
        if (object.GetEventDomain()) {
            NKikimrSchemeObjectEvents::TClassifierPublication item;
            *item.MutableEvent() = MakeClassifierEvent(database, object, context.GetActivityType());
            object.GetEventTopic().ToProto(item.MutableTopic());
            if (object.GetPoolPathId()) {
                object.GetPoolPathId().ToProto(item.MutablePool());
            }
            sql << " DECLARE $database AS Utf8; DECLARE $producer AS Uint64; DECLARE $body AS String;"
                << " $old = SELECT JSON_VALUE(config, '$.resource_pool' RETURNING Utf8) AS pool FROM `"
                << TResourcePoolClassifierConfig::GetBehaviour()->GetStorageTablePath()
                << "` WHERE database = $database_id AND name = $name;"
                << " $next = SELECT (MAX(last_seq_no) ?? 0ul) + 1ul AS seq_no, (MAX(producer) ?? $producer) AS producer"
                << " FROM `" << outbox << "` WHERE database = $database AND seq_no = 0ul;"
                << " UPSERT INTO `" << outbox << "` (database, seq_no, producer, last_seq_no, body)"
                << " SELECT $database AS database, 0ul AS seq_no, producer, seq_no AS last_seq_no, '' AS body FROM $next"
                << " UNION ALL SELECT $database AS database, seq_no, producer, seq_no AS last_seq_no, $body AS body FROM $next;"
                << " UPSERT INTO `" << GetClassifierPoolDrainsPath() << "` (database, pool, seq_no)"
                << " SELECT $database_id AS database, previous.pool AS pool, counter.seq_no AS seq_no"
                << " FROM $old AS previous CROSS JOIN $next AS counter WHERE previous.pool IS NOT NULL;";
            addParam("$database", Ydb::Type::UTF8, TYDBValue::Utf8(database));
            addParam("$producer", Ydb::Type::UINT64, TYDBValue::UInt64(RandomNumber<ui64>() | (1ull << 63)));
            addParam("$body", Ydb::Type::STRING, TYDBValue::RawBytes(item.SerializeAsString()));
        }
        sql << " UPSERT INTO `" << GetClassifierProgressPath() << "` SELECT database, name, owner_id, local_id, producer, seq_no"
            << " FROM `" << GetClassifierOwnersPath() << "` WHERE database = $database_id AND name = $name;"
            << " DELETE FROM `" << GetClassifierOwnersPath() << "` WHERE database = $database_id AND name = $name;";
        request.mutable_query()->set_yql_text(sql);
        stages.push_back(std::make_shared<TStage>(std::move(request)));
    }
    return stages;
}

IActor* CreatePoolDrainBarrier(const TString& database, const TString& databaseId, const TString& poolId,
    std::function<void(const TString&)> callback)
{
    return new TPoolDrainBarrier(database, databaseId, poolId, std::move(callback));
}

IActor* CreateClassifierPublisher() {
    return new TClassifierPublisher();
}

}
