#include "scheme_events.h"
#include "fetcher.h"
#include "manager.h"

#include <ydb/core/base/path.h>
#include <ydb/core/resource_pools/resource_pool_settings.h>
#include <ydb/core/scheme_object_events/events.h>
#include <ydb/core/scheme_object_events/sender.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/query_actor/query_actor.h>
#include <ydb/services/metadata/service.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/random/random.h>

namespace NKikimr::NWorkloadManager {

TString GetClassifierOutboxPath() {
    return TResourcePoolClassifierConfig::GetBehaviour()->GetStorageTablePath() + "_events";
}

TString GetClassifierRejectedPath() {
    return TResourcePoolClassifierConfig::GetBehaviour()->GetStorageTablePath() + "_rejected";
}

TString GetClassifierQuarantinePath() {
    return TResourcePoolClassifierConfig::GetBehaviour()->GetStorageTablePath() + "_quarantine";
}

TString GetClassifierPoolDropsPath() {
    return TResourcePoolClassifierConfig::GetBehaviour()->GetStorageTablePath() + "_pool_drops";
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

TString PoolDropPrefix(const TString& poolId, const TPathId& pathId) {
    return TStringBuilder() << poolId << "/" << pathId.OwnerId << "/" << pathId.LocalPathId << "/";
}

class TCheckPoolDrop: public TStage {
public:
    using TStage::TStage;

    TConclusionStatus HandleResult(const Ydb::Table::ExecuteQueryResult& result) const override {
        if (result.result_sets_size() != 2 || result.result_sets(1).rows_size()) {
            return TConclusionStatus::Fail("Cannot attach classifier while resource pool drop is in progress");
        }
        if (result.result_sets(0).rows_size()) {
            return TConclusionStatus::Fail(TString(UnconfirmedPoolDrop));
        }
        return TConclusionStatus::Success();
    }
};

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
    TString PoolName;
    TString Rejection;
    TString QuarantineName;
    bool MayDetach = false;
    TVector<TOutboxRecord> Records;
};

class TOutboxQuery: public TQueryBase {
public:
    explicit TOutboxQuery(const TString& database, ui64 delivered = 0, const TString& rejection = {})
        : TQueryBase(NKikimrServices::METADATA_PROVIDER, {}, {}, true)
        , Database(database)
        , Delivered(delivered)
        , Rejection(rejection)
    {}

    explicit TOutboxQuery(const TEvOutboxBatch& rejected)
        : TOutboxQuery(rejected.Database, rejected.Records.back().SeqNo, rejected.Rejection)
    {
        QuarantineName = rejected.QuarantineName;
        Domain = rejected.Topic.Domain;
        MayDetach = rejected.MayDetach;
    }

private:
    void OnRunQuery() override {
        const auto& table = GetClassifierOutboxPath();
        if (Delivered) {
            NYdb::TParamsBuilder params;
            params.AddParam("$database").Utf8(Database).Build();
            params.AddParam("$delivered").Uint64(Delivered).Build();
            TStringBuilder sql;
            sql << "DECLARE $database AS Utf8; DECLARE $delivered AS Uint64;";
            if (Rejection) {
                params.AddParam("$reason").Utf8(Rejection).Build();
                sql << " DECLARE $reason AS Utf8;";
                if (QuarantineName) {
                    params.AddParam("$name").Utf8(QuarantineName).Build();
                    params.AddParam("$owner").Uint64(Domain.OwnerId).Build();
                    params.AddParam("$local").Uint64(Domain.LocalPathId).Build();
                    sql << " DECLARE $name AS Utf8; DECLARE $owner AS Uint64; DECLARE $local AS Uint64;"
                        << " UPSERT INTO `" << GetClassifierQuarantinePath() << "`"
                        << " SELECT database, $owner AS owner_id, $local AS local_id, $name AS name, producer, seq_no"
                        << (MayDetach ? ", true AS may_detach" : "")
                        << " FROM `" << table << "` WHERE database = $database AND seq_no = $delivered;";
                }
                sql << " UPSERT INTO `" << GetClassifierRejectedPath() << "`"
                    << " SELECT database, seq_no, producer, last_seq_no, body, $reason AS reason FROM `" << table
                    << "` WHERE database = $database AND seq_no > 0ul AND seq_no <= $delivered;";
            }
            sql << " DELETE FROM `" << table << "` WHERE database = $database AND seq_no > 0ul AND seq_no <= $delivered;";
            RunDataQuery(sql, &params, TTxControl::BeginAndCommitTx(), TDuration::Seconds(5));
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
        if (!Classifiers.empty()) {
            THashSet<TString> quarantined;
            while (rows.TryNextRow()) {
                quarantined.emplace(rows.ColumnParser("name").GetOptionalUtf8().value_or(""));
            }
            for (size_t index = 0; index < Classifiers.size(); ++index) {
                if (!quarantined.contains(Classifiers[index])) {
                    continue;
                }
                if (index == 0) {
                    Batch->Rejection = "Classifier has unverified earlier events";
                    Batch->Records.resize(1);
                } else {
                    Batch->Records.resize(index);
                }
                break;
            }
            return Finish();
        }
        while (rows.TryNextRow()) {
            const TString database(rows.ColumnParser("database").GetOptionalUtf8().value_or(""));
            if (Batch->Rejection || (Batch->Database && Batch->Database != database)) {
                break;
            }
            const auto producer = rows.ColumnParser("producer").GetOptionalUint64().value_or(0);
            const auto seqNo = rows.ColumnParser("seq_no").GetOptionalUint64().value_or(0);
            Batch->Database = database;
            const auto body = rows.ColumnParser("body").GetOptionalString().value_or("");
            NKikimrSchemeObjectEvents::TClassifierPublication item;
            if (!database || !producer || !seqNo || (Batch->Producer && producer != Batch->Producer) || !item.ParseFromString(body)) {
                return Finish(Ydb::StatusIds::INTERNAL_ERROR, "Malformed classifier outbox row");
            }
            const bool legacy = !item.HasEvent();
            if (legacy && !Batch->Records.empty()) {
                break;
            }
            auto& event = *item.MutableEvent();
            if ((legacy && (item.HasTopic() || item.HasPool() || !event.ParseFromString(body)))
                || (!legacy && !item.HasTopic()) || !event.GetEntity().GetPath().HasPathId()
                || event.GetEntity().GetPath().GetPath() != database
                || !(event.HasResourcePoolClassifierCreated() || event.HasResourcePoolClassifierAltered()
                    || event.HasResourcePoolClassifierDropped()))
            {
                return Finish(Ydb::StatusIds::INTERNAL_ERROR, "Invalid classifier outbox event");
            }
            const TEventTopicIdentity topic{TPathId::FromProto(event.GetEntity().GetPath().GetPathId()),
                item.HasTopic() ? TPathId::FromProto(item.GetTopic()) : TPathId{}};
            const auto pool = item.HasPool() ? TPathId::FromProto(item.GetPool()) : TPathId{};
            TString poolName = event.HasResourcePoolClassifierCreated()
                ? event.GetResourcePoolClassifierCreated().GetSettings().GetResourcePool()
                : event.GetResourcePoolClassifierAltered().GetSettings().GetResourcePool();
            if (poolName == NResourcePool::DEFAULT_POOL_ID) {
                poolName.clear();
            }
            if (!topic.Domain || (!legacy && (!topic.Topic || bool(poolName) != bool(pool))) || poolName.Contains('/')) {
                return Finish(Ydb::StatusIds::INTERNAL_ERROR, "Missing classifier publication identity");
            }
            if (!Batch->Records.empty() && (Batch->Topic != topic || Batch->Pool != pool || Batch->PoolName != poolName)) {
                break;
            }
            const auto& name = event.HasResourcePoolClassifierCreated() ? event.GetResourcePoolClassifierCreated().GetName()
                : event.HasResourcePoolClassifierAltered() ? event.GetResourcePoolClassifierAltered().GetName()
                : event.GetResourcePoolClassifierDropped().GetName();
            if (name.empty()) {
                return Finish(Ydb::StatusIds::INTERNAL_ERROR, "Missing classifier name");
            }
            if (Batch->Records.empty()) {
                Batch->QuarantineName = name;
                Batch->MayDetach = !event.HasResourcePoolClassifierCreated();
            }
            if (legacy) {
                Batch->Rejection = "Legacy classifier event has no verifiable topic or pool identity";
            } else {
                Classifiers.emplace_back(name);
            }
            Batch->Topic = topic;
            Batch->Pool = pool;
            Batch->PoolName = poolName;
            Batch->Producer = producer;
            event.SetProducerId(producer);
            event.SetSeqNo(seqNo);
            event.SetVersion(seqNo);
            Batch->Records.push_back({seqNo, event.SerializeAsString()});
        }
        if (Classifiers.empty()) {
            return Finish();
        }
        NYdb::TParamsBuilder params;
        params.AddParam("$database").Utf8(Batch->Database).Build();
        params.AddParam("$owner").Uint64(Batch->Topic.Domain.OwnerId).Build();
        params.AddParam("$local").Uint64(Batch->Topic.Domain.LocalPathId).Build();
        auto& names = params.AddParam("$names").BeginList();
        for (const auto& classifier : Classifiers) {
            names.AddListItem().Utf8(classifier);
        }
        names.EndList().Build();
        RunDataQuery(TStringBuilder()
            << "DECLARE $database AS Utf8; DECLARE $owner AS Uint64; DECLARE $local AS Uint64; DECLARE $names AS List<Utf8>;"
            << " SELECT name FROM `" << GetClassifierQuarantinePath() << "` WHERE database = $database"
            << " AND owner_id = $owner AND local_id = $local AND name IN $names;",
            &params, TTxControl::BeginAndCommitTx(), TDuration::Seconds(5));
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
    const TString Rejection;
    TVector<TString> Classifiers;
    TString QuarantineName;
    TPathId Domain;
    bool MayDetach = false;
    THolder<TEvOutboxBatch> Batch = MakeHolder<TEvOutboxBatch>();
};

class TResolveClassifierPublication: public TActorBootstrapped<TResolveClassifierPublication> {
    using TNavigate = NSchemeCache::TSchemeCacheNavigate;

public:
    TResolveClassifierPublication(const TActorId& owner, THolder<TEvOutboxBatch> batch)
        : Owner(owner)
        , Batch(std::move(batch))
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        auto request = MakeHolder<TNavigate>();
        auto add = [&](const TString& path, TNavigate::EOp operation) {
            auto& entry = request->ResultSet.emplace_back();
            entry.Path = SplitPath(path);
            entry.RequestType = TNavigate::TEntry::ERequestType::ByPath;
            entry.Operation = operation;
            entry.ShowPrivatePath = true;
            entry.SyncVersion = true;
        };
        add(MakeEventsTopicPath(Batch->Database), TNavigate::OpTopic);
        if (Batch->PoolName) {
            add(Batch->Database + "/.metadata/workload_manager/pools/" + Batch->PoolName, TNavigate::OpPath);
        }
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()), IEventHandle::FlagTrackDelivery);
    }

private:
    STRICT_STFUNC(StateWork,
        hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
        sFunc(TEvents::TEvUndelivered, Retry);
        sFunc(TEvents::TEvPoison, PassAway);
    )

    void Retry() {
        Batch->Records.clear();
        Reply();
    }

    void Reply(const TString& rejection = {}) {
        Batch->Rejection = rejection;
        Send(Owner, Batch.Release());
        PassAway();
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& result = ev->Get()->Request;
        if (!result || result->ResultSet.size() != (Batch->PoolName ? 2 : 1)) {
            return Retry();
        }
        const auto& topic = result->ResultSet.front();
        if (topic.Status != TNavigate::EStatus::Ok || topic.Kind != TNavigate::KindTopic || !topic.DomainInfo
            || !topic.DomainInfo->DomainKey || !topic.TableId.PathId)
        {
            return Retry();
        }
        if (topic.DomainInfo->DomainKey != Batch->Topic.Domain) {
            return Reply("Classifier database identity changed");
        }
        if (topic.TableId.PathId != Batch->Topic.Topic) {
            return Reply("Classifier topic identity changed");
        }
        if (Batch->PoolName) {
            const auto& pool = result->ResultSet.back();
            if (pool.Status == TNavigate::EStatus::PathErrorUnknown) {
                return Reply("Classifier resource pool no longer exists");
            }
            if (pool.Status != TNavigate::EStatus::Ok || !pool.DomainInfo) {
                return Retry();
            }
            if (pool.DomainInfo->DomainKey != Batch->Topic.Domain || pool.Kind != TNavigate::KindResourcePool) {
                return Reply("Classifier resource pool was replaced");
            }
            if (!pool.ResourcePoolInfo || !pool.ResourcePoolInfo->Description.HasPathId()) {
                return Retry();
            }
            const auto pathId = TPathId::FromProto(pool.ResourcePoolInfo->Description.GetPathId());
            if (!pathId) {
                return Retry();
            }
            if (Batch->Pool != pathId) {
                return Reply("Classifier resource pool identity changed");
            }
        }
        Reply();
    }

    const TActorId Owner;
    THolder<TEvOutboxBatch> Batch;
};

struct TEvPoolDrainResult: TEventLocal<TEvPoolDrainResult, EventSpaceBegin(TEvents::ES_PRIVATE) + 1> {
    bool Pending = false;
    bool Attempted = false;
    ui64 Prefix = 0;
    TString Error;
};

class TPoolDrainQuery: public TQueryBase {
public:
    TPoolDrainQuery(const TString& database, const TString& databaseId, const TString& poolId, ui64 token,
        TPathId domain, TPathId poolPath, ui64 prefix)
        : TQueryBase(NKikimrServices::METADATA_PROVIDER, {}, {}, true)
        , DatabasePath(database)
        , DatabaseId(databaseId)
        , PoolId(poolId)
        , Token(token)
        , Domain(domain)
        , PoolPrefix(PoolDropPrefix(poolId, poolPath))
        , Prefix(prefix)
    {}

private:
    void OnRunQuery() override {
        NYdb::TParamsBuilder params;
        params.AddParam("$database").Utf8(DatabasePath).Build();
        params.AddParam("$database_id").Utf8(DatabaseId).Build();
        params.AddParam("$pool").Utf8(PoolId).Build();
        params.AddParam("$key_prefix").Utf8(PoolPrefix).Build();
        params.AddParam("$prefix").Uint64(Prefix).Build();
        params.AddParam("$owner").Uint64(Domain.OwnerId).Build();
        params.AddParam("$local").Uint64(Domain.LocalPathId).Build();
        RunDataQuery(TStringBuilder()
            << "DECLARE $database AS Utf8; DECLARE $database_id AS Utf8; DECLARE $pool AS Utf8;"
            << " DECLARE $prefix AS Uint64; DECLARE $key_prefix AS Utf8; DECLARE $owner AS Uint64; DECLARE $local AS Uint64;"
            << " SELECT name FROM `" << TResourcePoolClassifierConfig::GetBehaviour()->GetStorageTablePath()
            << "` WHERE database = $database_id AND JSON_VALUE(config, '$.resource_pool' RETURNING Utf8) = $pool LIMIT 1;"
            << " SELECT seq_no FROM `" << GetClassifierOutboxPath()
            << "` WHERE database = $database AND seq_no IN (SELECT seq_no FROM `" << GetClassifierPoolDrainsPath()
            << "` WHERE database = $database_id AND pool = $pool);"
            << " SELECT token FROM `" << GetClassifierPoolDropsPath()
            << "` WHERE database = $database_id AND (pool = $pool OR StartsWith(pool, $key_prefix)) AND deadline > CurrentUtcTimestamp();"
            << " SELECT seq_no FROM `" << GetClassifierOutboxPath()
            << "` WHERE database = $database AND seq_no > 0ul AND seq_no <= $prefix ORDER BY seq_no DESC LIMIT 1;"
            << " SELECT name FROM `" << GetClassifierQuarantinePath() << "` WHERE database = $database"
            << " AND owner_id = $owner AND local_id = $local AND may_detach LIMIT 1;",
            &params, TTxControl::BeginTx(), TDuration::Seconds(5));
    }

    void OnQueryResult() override {
        if (Acquiring) {
            return Finish();
        }
        if (ResultSets.size() != 5) {
            return Finish(Ydb::StatusIds::INTERNAL_ERROR, "Missing classifier publication result");
        }
        if (ResultSets[0].RowsCount()) {
            return Finish(Ydb::StatusIds::PRECONDITION_FAILED, "A classifier still references the resource pool");
        }
        if (ResultSets[2].RowsCount()) {
            return Finish(Ydb::StatusIds::PRECONDITION_FAILED, "Resource pool drop already in progress");
        }
        if (ResultSets[4].RowsCount()) {
            return Finish(Ydb::StatusIds::PRECONDITION_FAILED, "Unverified classifier detachment in quarantine");
        }
        NYdb::TResultSetParser prefix(ResultSets[3]);
        if (prefix.TryNextRow()) {
            Result->Prefix = prefix.ColumnParser("seq_no").GetOptionalUint64().value_or(0);
        }
        Result->Pending = Result->Prefix || ResultSets[1].RowsCount() != 0;
        if (Result->Pending) {
            return CommitTransaction();
        }
        Acquiring = true;
        NYdb::TParamsBuilder params;
        params.AddParam("$database_id").Utf8(DatabaseId).Build();
        params.AddParam("$pool").Utf8(PoolPrefix + ToString(Token)).Build();
        params.AddParam("$token").Uint64(Token).Build();
        RunDataQuery(TStringBuilder()
            << "DECLARE $database_id AS Utf8; DECLARE $pool AS Utf8; DECLARE $token AS Uint64;"
            << " UPSERT INTO `" << GetClassifierPoolDropsPath() << "` (database, pool, token, deadline)"
            << " VALUES ($database_id, $pool, $token, CurrentUtcTimestamp() + Interval('PT5M'));",
            &params, TTxControl::ContinueAndCommitTx(), TDuration::Seconds(5));
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        if (status != Ydb::StatusIds::SUCCESS) {
            Result->Error = TStringBuilder() << "Cannot verify classifier publication before dropping pool " << PoolId
                << ": " << issues.ToOneLineString();
        }
        Result->Attempted = Acquiring;
        Send(Owner, Result.Release());
    }

    const TString DatabasePath;
    const TString DatabaseId;
    const TString PoolId;
    const ui64 Token;
    const TPathId Domain;
    const TString PoolPrefix;
    const ui64 Prefix;
    bool Acquiring = false;
    THolder<TEvPoolDrainResult> Result = MakeHolder<TEvPoolDrainResult>();
};

class TPoolDrainBarrier: public TActorBootstrapped<TPoolDrainBarrier> {
    using TNavigate = NSchemeCache::TSchemeCacheNavigate;

public:
    TPoolDrainBarrier(const TString& database, const TString& databaseId, const TString& poolId, ui64 token,
        std::function<void(TPoolDrainResult)> callback)
        : Database(CanonizePath(database))
        , DatabaseId(databaseId)
        , PoolId(poolId)
        , Token(token)
        , Callback(std::move(callback))
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        Schedule(TDuration::Seconds(30), new TEvents::TEvWakeup(1));
        auto request = MakeHolder<TNavigate>();
        auto& entry = request->ResultSet.emplace_back();
        entry.Path = SplitPath(Database + "/.metadata/workload_manager/pools/" + PoolId);
        entry.RequestType = TNavigate::TEntry::ERequestType::ByPath;
        entry.Operation = TNavigate::OpPath;
        entry.ShowPrivatePath = true;
        entry.SyncVersion = true;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
    }

private:
    STRICT_STFUNC(StateWork,
        hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
        sFunc(NMetadata::NProvider::TEvManagerPrepared, Check);
        hFunc(TEvPoolDrainResult, Handle);
        hFunc(TEvents::TEvWakeup, Handle);
    )

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& result = ev->Get()->Request;
        if (result && result->ResultSet.size() == 1) {
            const auto& pool = result->ResultSet.front();
            if (pool.Status == TNavigate::EStatus::PathErrorUnknown) {
                Callback({.Error = TStringBuilder() << "Path `" << Database << "/.metadata/workload_manager/pools/"
                    << PoolId << "` does not exist", .Missing = true});
                return PassAway();
            }
            if (pool.Status == TNavigate::EStatus::Ok && pool.DomainInfo
                && pool.ResourcePoolInfo && pool.ResourcePoolInfo->Description.HasPathId())
            {
                Domain = pool.DomainInfo->DomainKey;
                PoolPath = TPathId::FromProto(pool.ResourcePoolInfo->Description.GetPathId());
                if (Domain && PoolPath) {
                    Send(NMetadata::NProvider::MakeServiceId(SelfId().NodeId()),
                        new NMetadata::NProvider::TEvPrepareManager(TResourcePoolClassifierConfig::GetBehaviour()));
                    return;
                }
            }
        }
        Callback({.Error = "Cannot verify resource pool identity before drop"});
        PassAway();
    }

    void Check() {
        ActiveQuery = Register(new TPoolDrainQuery(Database, DatabaseId, PoolId, Token, Domain, PoolPath, Prefix));
    }

    void Handle(TEvPoolDrainResult::TPtr& ev) {
        if (ev->Sender != ActiveQuery) {
            return;
        }
        ActiveQuery = {};
        if (ev->Get()->Attempted && (TimedOut || ev->Get()->Error)) {
            Register(CreateReleasePoolDrop(DatabaseId, PoolId, Token, [] {}));
        }
        if (TimedOut) {
            return PassAway();
        }
        if (ev->Get()->Pending && !ev->Get()->Error) {
            Prefix = ev->Get()->Prefix;
            Schedule(TDuration::MilliSeconds(250), new TEvents::TEvWakeup());
            return;
        }
        Callback({.PathId = PoolPath, .Error = ev->Get()->Error});
        PassAway();
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (!ev->Get()->Tag) {
            return Check();
        }
        TimedOut = true;
        Callback({.Error = TStringBuilder() << "Timed out waiting for classifier publication before dropping pool " << PoolId});
        if (!ActiveQuery) {
            PassAway();
        }
    }

    const TString Database;
    const TString DatabaseId;
    const TString PoolId;
    const ui64 Token;
    const std::function<void(TPoolDrainResult)> Callback;
    TPathId Domain;
    TPathId PoolPath;
    ui64 Prefix = Max<ui64>();
    TActorId ActiveQuery;
    bool TimedOut = false;
};

struct TEvPoolDropReleased: TEventLocal<TEvPoolDropReleased, EventSpaceBegin(TEvents::ES_PRIVATE) + 2> {
    explicit TEvPoolDropReleased(bool success)
        : Success(success)
    {}

    const bool Success;
};

class TReleasePoolDropQuery: public TQueryBase {
public:
    TReleasePoolDropQuery(const TString& databaseId, const TString& poolId, ui64 token)
        : TQueryBase(NKikimrServices::METADATA_PROVIDER, {}, {}, true)
        , DatabaseId(databaseId)
        , PoolId(poolId)
        , Token(token)
    {}

private:
    void OnRunQuery() override {
        NYdb::TParamsBuilder params;
        params.AddParam("$database_id").Utf8(DatabaseId).Build();
        params.AddParam("$pool").Utf8(PoolId).Build();
        params.AddParam("$token").Uint64(Token).Build();
        RunDataQuery(TStringBuilder()
            << "DECLARE $database_id AS Utf8; DECLARE $pool AS Utf8; DECLARE $token AS Uint64;"
            << " DELETE FROM `" << GetClassifierPoolDropsPath()
            << "` WHERE database = $database_id AND (pool = $pool OR StartsWith(pool, $pool || '/'u)) AND token = $token;",
            &params, TTxControl::BeginAndCommitTx(), TDuration::Seconds(5));
    }

    void OnQueryResult() override {
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        if (status != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_ERROR_COMP(NKikimrServices::METADATA_PROVIDER, "Failed to release resource pool drop lease",
                {"database", DatabaseId}, {"pool", PoolId}, {"issues", issues.ToOneLineString()});
        }
        Send(Owner, new TEvPoolDropReleased(status == Ydb::StatusIds::SUCCESS));
    }

    const TString DatabaseId;
    const TString PoolId;
    const ui64 Token;
};

class TReleasePoolDrop: public TActorBootstrapped<TReleasePoolDrop> {
public:
    TReleasePoolDrop(const TString& databaseId, const TString& poolId, ui64 token, std::function<void()> callback)
        : DatabaseId(databaseId)
        , PoolId(poolId)
        , Token(token)
        , Callback(std::move(callback))
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        Release();
    }

private:
    STRICT_STFUNC(StateWork,
        hFunc(TEvPoolDropReleased, Handle);
        sFunc(TEvents::TEvWakeup, Release);
    )

    void Release() {
        Register(new TReleasePoolDropQuery(DatabaseId, PoolId, Token));
    }

    void Handle(TEvPoolDropReleased::TPtr& ev) {
        if (!ev->Get()->Success) {
            Schedule(RetryDelay, new TEvents::TEvWakeup());
            RetryDelay = Min(RetryDelay * 2, TDuration::Seconds(5));
            return;
        }
        Callback();
        PassAway();
    }

    const TString DatabaseId;
    const TString PoolId;
    const ui64 Token;
    const std::function<void()> Callback;
    TDuration RetryDelay = TDuration::MilliSeconds(100);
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
        EndOfRound = false;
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
        if (!EndOfRound && !Scan && Deliveries.size() < MaxSenders) {
            Scan = Register(new TOutboxQuery(Cursor));
            ScanDeadline = TActivationContext::Now() + DeliveryTimeout;
        }
    }

    void Handle(TEvOutboxBatch::TPtr& ev) {
        if (ev->Sender != Scan) {
            if (Deliveries.erase(ev->Sender)) {
                if (!ev->Get()->Records.empty()) {
                    Publish(*ev->Get());
                }
                ReadOutbox();
            }
            return;
        }
        Scan = {};
        auto& batch = *ev->Get();
        Cursor = batch.Database;
        if (!Cursor) {
            EndOfRound = true;
            return;
        }
        const bool busy = AnyOf(Deliveries, [&](const auto& entry) { return entry.second.Database == Cursor; });
        if (!busy && !batch.Records.empty()) {
            if (batch.Rejection) {
                Publish(batch);
            } else {
                const auto lastSeqNo = batch.Records.back().SeqNo;
                const auto resolver = Register(new TResolveClassifierPublication(SelfId(), ev->Release()));
                Deliveries.emplace(resolver, TDelivery{Cursor, lastSeqNo, TActivationContext::Now() + DeliveryTimeout});
            }
        }
        ReadOutbox();
    }

    void Publish(TEvOutboxBatch& batch) {
        if (batch.Rejection) {
            batch.Records.resize(1);
        }
        const auto lastSeqNo = batch.Records.back().SeqNo;
        TDelivery delivery{batch.Database, lastSeqNo, TActivationContext::Now() + DeliveryTimeout};
        if (batch.Rejection) {
            YDB_LOG_ERROR_COMP(NKikimrServices::METADATA_PROVIDER, "Classifier publication rejected",
                {"database", batch.Database}, {"lastSeqNo", lastSeqNo}, {"reason", batch.Rejection});
            delivery.Confirming = true;
            Deliveries.emplace(Register(new TOutboxQuery(batch)), delivery);
        } else {
            const auto sender = Register(CreateEventSender(SelfId(), batch.Producer, MakeEventsTopicPath(batch.Database),
                std::move(batch.Records), batch.Pool, batch.Topic));
            Deliveries.emplace(sender, delivery);
        }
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
            Deliveries.erase(ev->Sender);
            ReadOutbox();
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
    bool EndOfRound = false;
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
        const auto& pool = object.GetClassifierSettings().ResourcePool;
        if (context.GetActivityType() != TActivity::Drop && pool && *pool != NResourcePool::DEFAULT_POOL_ID) {
            Ydb::Table::ExecuteDataQueryRequest check;
            auto& params = *check.mutable_parameters();
            *params["$database_id"].mutable_type() = TYDBType::Primitive(Ydb::Type::UTF8);
            *params["$database_id"].mutable_value() = TYDBValue::Utf8(object.GetDatabase());
            *params["$pool"].mutable_type() = TYDBType::Primitive(Ydb::Type::UTF8);
            *params["$pool"].mutable_value() = TYDBValue::Utf8(*pool);
            *params["$key_prefix"].mutable_type() = TYDBType::Primitive(Ydb::Type::UTF8);
            *params["$key_prefix"].mutable_value() = TYDBValue::Utf8(PoolDropPrefix(*pool, object.GetPoolPathId()));
            check.mutable_query()->set_yql_text(TStringBuilder()
                << "DECLARE $database_id AS Utf8; DECLARE $pool AS Utf8; DECLARE $key_prefix AS Utf8;"
                << " $attempts = SELECT token, deadline FROM `" << GetClassifierPoolDropsPath()
                << "` WHERE database = $database_id AND (pool = $pool OR StartsWith(pool, $key_prefix));"
                << " SELECT token FROM $attempts LIMIT 1;"
                << " SELECT token FROM $attempts WHERE deadline > CurrentUtcTimestamp() LIMIT 1;");
            stages.push_back(std::make_shared<TCheckPoolDrop>(std::move(check)));
        }
        if (object.IsReplay() && context.GetActivityType() != TActivity::Create) {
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
        if (!object.IsReplay() && object.GetEventDomain()) {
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
        sql << " UPSERT INTO `" << GetClassifierProgressPath() << "` (database, name, owner_id, local_id, producer, seq_no)"
            << " SELECT old.database AS database, old.name AS name, old.owner_id AS owner_id, old.local_id AS local_id,"
            << " old.producer AS producer, old.seq_no AS seq_no FROM `" << GetClassifierOwnersPath() << "` AS old"
            << " LEFT JOIN `" << GetClassifierProgressPath() << "` AS saved ON old.database = saved.database"
            << " AND old.name = saved.name AND old.owner_id = saved.owner_id AND old.local_id = saved.local_id"
            << " AND old.producer = saved.producer WHERE old.database = $database_id AND old.name = $name"
            << " AND (saved.seq_no IS NULL OR old.seq_no > saved.seq_no);";
        if (!object.IsReplay()) {
            sql << " DELETE FROM `" << GetClassifierOwnersPath() << "` WHERE database = $database_id AND name = $name;";
        }
        request.mutable_query()->set_yql_text(sql);
        stages.push_back(std::make_shared<TStage>(std::move(request)));
    }
    return stages;
}

bool TPoolDrainResult::BindDrop(NKikimrSchemeOp::TModifyScheme& request) const {
    if (Missing || Error || !PathId || (request.GetDrop().HasId() && request.GetDrop().GetId() != PathId.LocalPathId)) {
        return false;
    }
    request.MutableDrop()->SetId(PathId.LocalPathId);
    auto& condition = *request.AddApplyIf();
    condition.SetPathOwnerId(PathId.OwnerId);
    condition.SetPathId(PathId.LocalPathId);
    return true;
}

IActor* CreatePoolDrainBarrier(const TString& database, const TString& databaseId, const TString& poolId, ui64 token,
    std::function<void(TPoolDrainResult)> callback)
{
    return new TPoolDrainBarrier(database, databaseId, poolId, token, std::move(callback));
}

IActor* CreateReleasePoolDrop(const TString& databaseId, const TString& poolId, ui64 token, std::function<void()> callback) {
    return new TReleasePoolDrop(databaseId, poolId, token, std::move(callback));
}

IActor* CreateClassifierPublisher() {
    return new TClassifierPublisher();
}

}
