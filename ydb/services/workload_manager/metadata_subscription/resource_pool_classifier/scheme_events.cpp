#include "scheme_events.h"
#include "fetcher.h"
#include "manager.h"

#include <ydb/core/base/path.h>
#include <ydb/core/scheme_object_events/events.h>
#include <ydb/core/scheme_object_events/sender.h>
#include <ydb/library/query_actor/query_actor.h>

#include <util/random/random.h>

namespace NKikimr::NWorkloadManager {

TString GetClassifierOutboxPath() {
    return TResourcePoolClassifierConfig::GetBehaviour()->GetStorageTablePath() + "_events";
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
                << " DELETE FROM `" << table << "` WHERE database = $database AND seq_no > 0ul AND seq_no <= $delivered;", &params);
        } else {
            RunDataQuery(TStringBuilder() << "SELECT database, seq_no, producer, body FROM `" << table
                << "` WHERE seq_no > 0ul ORDER BY database, seq_no LIMIT 100;");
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
            NKikimrSchemeObjectEvents::TEvent event;
            if (!database || !producer || !seqNo || (Batch->Producer && producer != Batch->Producer)
                || !event.ParseFromString(rows.ColumnParser("body").GetOptionalString().value_or(""))
                || event.GetEntity().GetPath().GetPath() != database)
            {
                return Finish(Ydb::StatusIds::INTERNAL_ERROR, "Malformed classifier outbox row");
            }
            Batch->Database = database;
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
            sFunc(NMetadata::NProvider::TEvRefreshSubscriberData, ReadOutbox);
            sFunc(TEvents::TEvWakeup, ReadOutbox);
            hFunc(TEvOutboxBatch, Handle);
            hFunc(TEvSchemeObjectEvents::TEvDelivered, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void ReadOutbox() {
        Register(new TOutboxQuery());
    }

    void Handle(TEvOutboxBatch::TPtr& ev) {
        auto& batch = *ev->Get();
        if (batch.Records.empty()) {
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
            return;
        }

        Database = std::move(batch.Database);
        LastSeqNo = batch.Records.back().SeqNo;
        Sender = Register(CreateEventSender(SelfId(), batch.Producer, MakeEventsTopicPath(Database), std::move(batch.Records)));
    }

    void Handle(TEvSchemeObjectEvents::TEvDelivered::TPtr& ev) {
        const auto& delivered = ev->Get()->SeqNos;
        if (ev->Sender != Sender || delivered.empty() || delivered.back() != LastSeqNo) {
            return;
        }
        Send(Sender, new TEvents::TEvPoison());
        Sender = {};
        Register(new TOutboxQuery(Database, LastSeqNo));
    }

    void PassAway() override {
        if (Sender) {
            Send(Sender, new TEvents::TEvPoison());
        }
        TActorBootstrapped<TClassifierPublisher>::PassAway();
    }

    TActorId Sender;
    TString Database;
    ui64 LastSeqNo = 0;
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
            const auto event = MakeClassifierEvent(database, object, context.GetActivityType());
            sql << " DECLARE $database AS Utf8; DECLARE $producer AS Uint64; DECLARE $body AS String;"
                << " $next = SELECT (MAX(last_seq_no) ?? 0ul) + 1ul AS seq_no, (MAX(producer) ?? $producer) AS producer"
                << " FROM `" << outbox << "` WHERE database = $database AND seq_no = 0ul;"
                << " UPSERT INTO `" << outbox << "` (database, seq_no, producer, last_seq_no, body)"
                << " SELECT $database AS database, 0ul AS seq_no, producer, seq_no AS last_seq_no, '' AS body FROM $next"
                << " UNION ALL SELECT $database AS database, seq_no, producer, seq_no AS last_seq_no, $body AS body FROM $next;";
            addParam("$database", Ydb::Type::UTF8, TYDBValue::Utf8(database));
            addParam("$producer", Ydb::Type::UINT64, TYDBValue::UInt64(RandomNumber<ui64>() | (1ull << 63)));
            addParam("$body", Ydb::Type::STRING, TYDBValue::RawBytes(event.SerializeAsString()));
        }
        sql << " DELETE FROM `" << GetClassifierOwnersPath() << "` WHERE database = $database_id AND name = $name;";
        request.mutable_query()->set_yql_text(sql);
        stages.push_back(std::make_shared<TStage>(std::move(request)));
    }
    return stages;
}

IActor* CreateClassifierPublisher() {
    return new TClassifierPublisher();
}

}
