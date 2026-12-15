#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/protos/kqp_physical.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme_object_events/sender.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/query_actor/query_actor.h>
#include <ydb/public/api/grpc/ydb_scripting_v1.grpc.pb.h>
#include <ydb/services/workload_manager/metadata_subscription/manager.h>
#include <ydb/services/workload_manager/metadata_subscription/resource_pool_classifier/scheme_events.h>
#include <ydb/services/workload_manager/ut/common/workload_service_ut_common.h>

namespace NKikimr::NWorkloadManager {

namespace {

using TRequest = NKikimrSchemeObjectEvents::TApplyClassifier;

class TPublisherTestQuery: public TQueryBase {
public:
    enum class EAction {
        SeedUnavailableDatabases,
        CheckPublication,
        SeedLegacyOwner,
        SeedOlderOwner,
        SeedMixedQueue,
        CheckMixedQueue,
        ExpireDropAttempt,
    };

    static void Run(IYdbSetup& setup, EAction action) {
        NSchemeObjectEvents::TEventTopicIdentity identity;
        if (action == EAction::SeedMixedQueue) {
            const auto result = setup.Navigate(".metadata/scheme_object_events", NSchemeCache::TSchemeCacheNavigate::OpTopic);
            UNIT_ASSERT_VALUES_EQUAL(result->ResultSet.size(), 1);
            const auto& topic = result->ResultSet.front();
            UNIT_ASSERT(topic.DomainInfo);
            identity = {topic.DomainInfo->DomainKey, topic.TableId.PathId};
        }
        auto query = [&](TString& error) {
            auto promise = NThreading::NewPromise<TString>();
            setup.GetRuntime()->Register(new TPublisherTestQuery(action, promise, identity));
            error = promise.GetFuture().GetValue(FUTURE_WAIT_TIMEOUT);
            return error.empty();
        };
        if (action == EAction::CheckMixedQueue) {
            return IYdbSetup::WaitFor(FUTURE_WAIT_TIMEOUT, "mixed classifier queue", query);
        }
        TString error;
        UNIT_ASSERT_C(query(error), error);
    }

private:
    TPublisherTestQuery(EAction action, NThreading::TPromise<TString> promise, NSchemeObjectEvents::TEventTopicIdentity identity)
        : TQueryBase(NKikimrServices::METADATA_PROVIDER, {}, {}, true)
        , Action(action)
        , Identity(identity)
        , Promise(std::move(promise))
    {}

    void SeedMixedQueue() {
        NYdb::TParamsBuilder params;
        TStringBuilder sql;
        for (ui64 seqNo = 1; seqNo <= 8; ++seqNo) {
            sql << "DECLARE $body" << seqNo << " AS String; ";
        }
        sql << "UPSERT INTO `" << GetClassifierOutboxPath() << "` (database, seq_no, producer, last_seq_no, body) VALUES ";
        for (ui64 seqNo = 1; seqNo <= 8; ++seqNo) {
            NKikimrSchemeObjectEvents::TClassifierPublication publication;
            Identity.Topic.ToProto(publication.MutableTopic());
            auto& event = *publication.MutableEvent();
            auto& path = *event.MutableEntity()->MutablePath();
            path.SetPath("/Root");
            (seqNo == 1 ? TPathId(17, 18) : Identity.Domain).ToProto(path.MutablePathId());
            if (seqNo == 2 || seqNo == 6) {
                TPathId(17, 20).ToProto(publication.MutablePool());
                auto& created = *event.MutableResourcePoolClassifierCreated();
                created.SetName(seqNo == 2 ? "old" : "reports");
                created.MutableSettings()->SetResourcePool(seqNo == 2 ? "reporting" : "removed");
                created.MutableSettings()->SetRank(92);
            } else if (seqNo == 3 || seqNo == 5 || seqNo == 7) {
                auto& altered = *event.MutableResourcePoolClassifierAltered();
                altered.SetName(seqNo == 3 ? "switched" : seqNo == 5 ? "old" : "reports");
                altered.MutableSettings()->SetResourcePool("default");
                altered.MutableSettings()->SetRank(93);
            } else {
                event.MutableResourcePoolClassifierDropped()->SetName(seqNo == 4 ? "detached" : "independent");
            }
            params.AddParam(TStringBuilder() << "$body" << seqNo)
                .String(seqNo <= 4 ? event.SerializeAsString() : publication.SerializeAsString()).Build();
            sql << (seqNo == 1 ? "" : ", ") << "('/Root'u, " << seqNo << "ul, 300ul, " << seqNo << "ul, $body" << seqNo << ")";
        }
        RunDataQuery(sql, &params);
    }

    void OnRunQuery() override {
        if (Action == EAction::SeedLegacyOwner || Action == EAction::SeedOlderOwner) {
            return RunDataQuery(TStringBuilder()
                << "UPSERT INTO `" << GetClassifierOwnersPath() << "` (database, name, owner_id, local_id, producer, seq_no)"
                << " VALUES ('/Root'u, 'replicated'u, 19ul, 24ul, 17ul, "
                << (Action == EAction::SeedLegacyOwner ? 5 : 2) << "ul);");
        }
        if (Action == EAction::ExpireDropAttempt) {
            return RunDataQuery(TStringBuilder() << "UPDATE `" << GetClassifierPoolDropsPath()
                << "` SET deadline = CurrentUtcTimestamp() - Interval('PT1M') WHERE token = 42ul;");
        }
        if (Action == EAction::SeedMixedQueue) {
            return SeedMixedQueue();
        }
        if (Action == EAction::CheckMixedQueue) {
            return RunDataQuery(TStringBuilder()
                << "SELECT seq_no FROM `" << GetClassifierOutboxPath() << "` WHERE database = '/Root'u AND seq_no > 0ul;"
                << "SELECT seq_no FROM `" << GetClassifierRejectedPath() << "` WHERE database = '/Root'u AND"
                << " ((seq_no IN (1ul, 2ul, 3ul, 4ul) AND reason = 'Legacy classifier event has no verifiable topic or pool identity'u) OR"
                << " (seq_no IN (5ul, 7ul) AND reason = 'Classifier has unverified earlier events'u) OR"
                << " (seq_no = 6ul AND reason = 'Classifier resource pool no longer exists'u));"
                << "SELECT seq_no FROM `" << GetClassifierRejectedPath() << "` WHERE database = '/Root'u;");
        }
        if (Action == EAction::CheckPublication) {
            const auto outbox = GetClassifierOutboxPath();
            return RunDataQuery(TStringBuilder()
                << "SELECT seq_no FROM `" << outbox << "` WHERE database < '/Root'u AND seq_no > 0ul;"
                << "SELECT seq_no FROM `" << outbox << "` WHERE database = '/Root'u AND seq_no > 0ul;"
                << "SELECT seq_no FROM `" << GetClassifierPoolDrainsPath() << "` WHERE pool = 'reporting'u AND seq_no = 2ul;");
        }
        NYdb::TParamsBuilder params;
        TStringBuilder sql;
        for (ui64 index = 0; index < BlockedDatabases; ++index) {
            sql << "DECLARE $body" << index << " AS String; ";
        }
        sql << "UPSERT INTO `" << GetClassifierOutboxPath() << "` (database, seq_no, producer, last_seq_no, body) VALUES ";
        for (ui64 index = 0; index < BlockedDatabases; ++index) {
            const TString database = TStringBuilder() << "/Absent" << index;
            NKikimrSchemeObjectEvents::TClassifierPublication publication;
            TPathId(100 + index, 2).ToProto(publication.MutableTopic());
            auto& event = *publication.MutableEvent();
            event.MutableResourcePoolClassifierDropped()->SetName("pending");
            auto& path = *event.MutableEntity()->MutablePath();
            path.SetPath(database);
            TPathId(100 + index, 1).ToProto(path.MutablePathId());
            params.AddParam(TStringBuilder() << "$body" << index).String(publication.SerializeAsString()).Build();
            sql << (index ? ", " : "") << "('" << database << "'u, 1ul, " << 100 + index << "ul, 1ul, $body" << index << ")";
        }
        RunDataQuery(sql, &params);
    }

    void OnQueryResult() override {
        if (Action == EAction::CheckMixedQueue && (ResultSets.size() != 3 || ResultSets[0].RowsCount()
            || ResultSets[1].RowsCount() != 7 || ResultSets[2].RowsCount() != 7))
        {
            return Finish(Ydb::StatusIds::INTERNAL_ERROR, "Only the independent classifier event may leave the mixed queue");
        }
        if (Action == EAction::CheckPublication && (ResultSets.size() != 3 || ResultSets[0].RowsCount() != BlockedDatabases
            || ResultSets[1].RowsCount() || ResultSets[2].RowsCount() != 1))
        {
            return Finish(Ydb::StatusIds::INTERNAL_ERROR, "Expected blocked databases and two confirmed classifier events");
        }
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        Promise.SetValue(status == Ydb::StatusIds::SUCCESS ? TString() : ToString(status) + issues.ToOneLineString());
    }

    static constexpr ui64 BlockedDatabases = 12;
    const EAction Action;
    const NSchemeObjectEvents::TEventTopicIdentity Identity;
    NThreading::TPromise<TString> Promise;
};

class TApplyTestClassifier: public TActorBootstrapped<TApplyTestClassifier> {
public:
    TApplyTestClassifier(const TRequest& request, NThreading::TPromise<TString> promise)
        : Request(request)
        , Promise(std::move(promise))
    {}

    void Bootstrap() {
        ApplyClassifierEvent(Request, [promise = Promise](const TString& error, bool retry) mutable {
            promise.SetValue(retry ? TString("unexpected retry") : error);
        });
        PassAway();
    }

private:
    TRequest Request;
    NThreading::TPromise<TString> Promise;
};

NThreading::TFuture<TString> ReplayAsync(IYdbSetup& setup, const TRequest& request) {
    auto promise = NThreading::NewPromise<TString>();
    setup.GetRuntime()->Register(new TApplyTestClassifier(request, promise));
    return promise.GetFuture();
}

TString Replay(IYdbSetup& setup, const TRequest& request) {
    return ReplayAsync(setup, request).GetValue(FUTURE_WAIT_TIMEOUT);
}

void CheckRank(IYdbSetup& setup, std::optional<i64> rank) {
    IYdbSetup::WaitFor(FUTURE_WAIT_TIMEOUT, "replicated classifier", [&](TString& error) {
        const auto result = setup.ExecuteQuery(R"(SELECT Rank FROM `.sys/resource_pool_classifiers` WHERE Name = "replicated")",
            TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID));
        TSampleQueries::CheckSuccess(result);
        NYdb::TResultSetParser rows(result.GetResultSet(0));
        std::optional<i64> current;
        if (rows.TryNextRow()) {
            current = rows.ColumnParser("Rank").GetOptionalInt64();
        }
        error = current ? ToString(*current) : "classifier missing";
        return rank == current;
    });
}

TIntrusivePtr<IYdbSetup> CreateSetup() {
    return TYdbSetupSettings().Create([](Tests::TServerSettings& settings) {
        settings.AppConfig->MutableFeatureFlags()->SetEnableSchemeObjectEvents(true);
        settings.FeatureFlags.SetEnableSchemeObjectEvents(true);
    });
}

TPoolDrainResult DrainPool(IYdbSetup& setup, ui64 token) {
    auto acquired = NThreading::NewPromise<TPoolDrainResult>();
    setup.GetRuntime()->Register(CreatePoolDrainBarrier("/Root", "/Root", "reporting", token,
        [acquired](TPoolDrainResult result) mutable { acquired.SetValue(std::move(result)); }));
    return acquired.GetFuture().GetValue(FUTURE_WAIT_TIMEOUT);
}

TRequest CreateRequest() {
    TRequest request;
    request.SetDatabase("/Root");
    request.SetDatabaseId("/Root");
    request.MutableReplication()->SetOwnerId(19);
    request.MutableReplication()->SetLocalId(24);
    auto& event = *request.MutableEvent();
    event.MutableEntity()->MutablePath()->SetPath("/Source");
    event.SetSeqNo(1);
    event.SetProducerId(17);
    auto& change = *event.MutableResourcePoolClassifierCreated();
    change.SetName("replicated");
    change.MutableSettings()->SetRank(43);
    change.MutableSettings()->SetResourcePool(NResourcePool::DEFAULT_POOL_ID);
    change.MutableSettings()->SetMemberName("reporting");
    return request;
}

}

Y_UNIT_TEST_SUITE(ResourcePoolClassifierReplication) {
    Y_UNIT_TEST(ReplaysCommittedChangesOnlyOnce) {
        auto setup = CreateSetup();
        const auto create = CreateRequest();
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, create), "");
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, create), "");
        CheckRank(*setup, 43);

        auto alter = create;
        alter.MutableEvent()->SetSeqNo(2);
        auto& changed = *alter.MutableEvent()->MutableResourcePoolClassifierAltered();
        changed.SetName("replicated");
        changed.MutableSettings()->SetRank(57);
        changed.MutableSettings()->SetResourcePool(NResourcePool::DEFAULT_POOL_ID);
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, alter), "");
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, create), "");
        CheckRank(*setup, 57);

        auto drop = create;
        drop.MutableEvent()->SetSeqNo(3);
        drop.MutableEvent()->MutableResourcePoolClassifierDropped()->SetName("replicated");
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, drop), "");
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, drop), "");
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, alter), "");
        CheckRank(*setup, std::nullopt);
    }

    Y_UNIT_TEST(LocalDropDoesNotForgetACommittedCreate) {
        auto setup = CreateSetup();
        const auto create = CreateRequest();
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, create), "");
        CheckRank(*setup, 43);
        setup->ExecuteSchemeQuery("DROP RESOURCE POOL CLASSIFIER replicated;");
        CheckRank(*setup, std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, create), "");
        setup->WaitForClassifierPropagation();
        CheckRank(*setup, std::nullopt);

        auto other = create;
        other.MutableEvent()->SetProducerId(18);
        other.MutableEvent()->MutableResourcePoolClassifierCreated()->MutableSettings()->SetRank(77);
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, other), "");
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, create), "");
        CheckRank(*setup, 77);
        auto staleDrop = create;
        staleDrop.MutableEvent()->SetSeqNo(2);
        staleDrop.MutableEvent()->MutableResourcePoolClassifierDropped()->SetName("replicated");
        UNIT_ASSERT_STRING_CONTAINS(Replay(*setup, staleDrop), "unowned");
        CheckRank(*setup, 77);
    }

    Y_UNIT_TEST(ConcurrentDropsCanBeRedelivered) {
        auto setup = CreateSetup();
        auto request = CreateRequest();
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, request), "");
        CheckRank(*setup, 43);
        request.MutableEvent()->SetSeqNo(2);
        request.MutableEvent()->MutableResourcePoolClassifierDropped()->SetName("replicated");
        const auto first = ReplayAsync(*setup, request);
        const auto second = ReplayAsync(*setup, request);
        for (const auto& reply : {first, second}) {
            const auto& error = reply.GetValue(FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT_C(error.empty() || error == "unexpected retry", error);
        }
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, request), "");
        CheckRank(*setup, std::nullopt);
    }

    Y_UNIT_TEST(RemapsOnlyLiteralRootSegmentsInRejectPredicates) {
        auto setup = CreateSetup();
        setup->ExecuteSchemeQuery(R"(
            GRANT ALL ON `/Root` TO `test@user`;
            CREATE TABLE orders_42 (id Uint64 NOT NULL, PRIMARY KEY (id));
        )");
        auto request = CreateRequest();
        auto& settings = *request.MutableEvent()->MutableResourcePoolClassifierCreated()->MutableSettings();
        settings.ClearResourcePool();
        settings.ClearMemberName();
        settings.SetReject(true);
        settings.SetPath("/Source/orders_*");
        settings.SetFullScan("/Source/orders_*");
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, request), "");
        const auto options = TQueryRunnerSettings().PoolId("").UserSID("test@user");
        IYdbSetup::WaitFor(FUTURE_WAIT_TIMEOUT, "replayed reject classifier", [&](TString& error) {
            const auto result = setup->ExecuteQuery("SELECT * FROM orders_42;", options);
            error = result.GetIssues().ToOneLineString();
            return result.GetStatus() == NYdb::EStatus::PRECONDITION_FAILED &&
                error.Contains("Request is rejected by classifier 'replicated'");
        });

        auto alter = request;
        alter.MutableEvent()->SetSeqNo(2);
        auto& changed = *alter.MutableEvent()->MutableResourcePoolClassifierAltered();
        changed.SetName("replicated");
        *changed.MutableSettings() = settings;
        changed.MutableSettings()->SetRank(55);
        changed.MutableSettings()->SetPath("/Source2/orders_*");
        changed.MutableSettings()->SetFullScan("*/orders_*");
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, alter), "");
        CheckRank(*setup, 55);
        const auto result = setup->ExecuteQuery(R"(
            SELECT HasPath, HasFullScan FROM `.sys/resource_pool_classifiers` WHERE Name = "replicated"
        )", TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID));
        TSampleQueries::CheckSuccess(result);
        NYdb::TResultSetParser rows(result.GetResultSet(0));
        UNIT_ASSERT(rows.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("HasPath").GetOptionalUtf8().value_or(""), "/Source2/orders_*");
        UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("HasFullScan").GetOptionalUtf8().value_or(""), "*/orders_*");
    }

    Y_UNIT_TEST(ArchivesLegacyOwnerBeforeAnotherReplicationReusesName) {
        auto setup = CreateSetup();
        setup->ExecuteSchemeQuery(R"(CREATE RESOURCE POOL CLASSIFIER seed WITH (RESOURCE_POOL = "default", RANK = 99);)");
        using TAction = TPublisherTestQuery::EAction;
        for (const auto seed : {TAction::SeedLegacyOwner, TAction::SeedOlderOwner}) {
            TPublisherTestQuery::Run(*setup, seed);
            auto request = CreateRequest();
            request.MutableReplication()->SetLocalId(seed == TAction::SeedLegacyOwner ? 25 : 26);
            UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, request), "");
            CheckRank(*setup, 43);
            request.MutableEvent()->SetSeqNo(2);
            request.MutableEvent()->MutableResourcePoolClassifierDropped()->SetName("replicated");
            UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, request), "");
            CheckRank(*setup, std::nullopt);
            auto old = CreateRequest();
            old.MutableEvent()->SetSeqNo(4);
            UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, old), "");
            setup->WaitForClassifierPropagation();
            CheckRank(*setup, std::nullopt);
        }
    }

    Y_UNIT_TEST(QuarantinesUnboundLegacyAndDependentChangesBeforeDroppingPool) {
        auto setup = CreateSetup();
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, CreateRequest()), "");
        setup->ExecuteSchemeQuery("CREATE RESOURCE POOL reporting WITH (CONCURRENT_QUERY_LIMIT = 5);");
        TSampleQueries::CheckSuccess(setup->ExecuteQuery("CREATE TOPIC `.metadata/scheme_object_events`;"));
        TPublisherTestQuery::Run(*setup, TPublisherTestQuery::EAction::SeedMixedQueue);
        UNIT_ASSERT_STRING_CONTAINS(DrainPool(*setup, 42).Error, "Unverified classifier detachment");
        TPublisherTestQuery::Run(*setup, TPublisherTestQuery::EAction::CheckMixedQueue);
    }

    Y_UNIT_TEST(PoolDropBlocksClassifierUntilSchemeRequestCompletes) {
        auto setup = CreateSetup();
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, CreateRequest()), "");
        setup->ExecuteSchemeQuery("CREATE RESOURCE POOL reporting WITH (CONCURRENT_QUERY_LIMIT = 5);");
        UNIT_ASSERT_VALUES_EQUAL(DrainPool(*setup, 42).Error, "");
        auto incoming = CreateRequest();
        auto& created = *incoming.MutableEvent()->MutableResourcePoolClassifierCreated();
        created.SetName("external_reports");
        created.MutableSettings()->SetResourcePool("reporting");
        created.MutableSettings()->SetRank(96);
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, incoming), "unexpected retry");
        TPublisherTestQuery::Run(*setup, TPublisherTestQuery::EAction::ExpireDropAttempt);
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, incoming), UnconfirmedPoolDrop);
        UNIT_ASSERT_VALUES_EQUAL(DrainPool(*setup, 43).Error, "");
        auto retryFinished = NThreading::NewPromise<void>();
        setup->GetRuntime()->Register(CreateReleasePoolDrop("/Root", "reporting", 43, [retryFinished]() mutable { retryFinished.SetValue(); }));
        retryFinished.GetFuture().GetValue(FUTURE_WAIT_TIMEOUT);
        const TString create = R"(CREATE RESOURCE POOL CLASSIFIER reports WITH (RESOURCE_POOL = "reporting", RANK = 90);)";
        for (const auto& statement : {create, TString(R"(ALTER RESOURCE POOL CLASSIFIER replicated SET (RESOURCE_POOL = "reporting");)")}) {
            const auto result = setup->ExecuteQuery(statement, TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID));
            UNIT_ASSERT_VALUES_UNEQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), TString{UnconfirmedPoolDrop});
        }
        auto released = NThreading::NewPromise<void>();
        setup->GetRuntime()->Register(CreateReleasePoolDrop("/Root", "reporting", 42, [released]() mutable { released.SetValue(); }));
        released.GetFuture().GetValue(FUTURE_WAIT_TIMEOUT);
        setup->ExecuteSchemeQuery(create);
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, incoming), "");
    }

    Y_UNIT_TEST(LatePoolDrainResultIsReleasedAfterTimeoutEvenIfFirstDeleteFails) {
        TPortManager ports;
        Tests::TServerSettings settings(ports.GetPort());
        settings.SetDomainName("Root").SetUseRealThreads(false).SetEnableMetadataProvider(true);
        settings.FeatureFlags.SetEnableResourcePools(true);
        settings.FeatureFlags.SetEnableSchemeObjectEvents(true);
        *settings.AppConfig->MutableFeatureFlags() = settings.FeatureFlags;
        Tests::TServer::TPtr server = new Tests::TServer(settings);
        auto& runtime = *server->GetRuntime();
        NKqp::InitRoot(server, runtime.AllocateEdgeActor());
        auto ddl = [&](const TString& sql) {
            using TScript = NGRpcService::TGrpcRequestOperationCall<Ydb::Scripting::ExecuteYqlRequest, Ydb::Scripting::ExecuteYqlResponse>;
            Ydb::Scripting::ExecuteYqlRequest request;
            request.set_script(sql);
            const auto response = runtime.WaitFuture(
                NRpcService::DoLocalRpc<TScript>(std::move(request), "/Root", Nothing(), runtime.GetActorSystem(0)), FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.operation().DebugString());
        };
        ddl("CREATE RESOURCE POOL reporting WITH (CONCURRENT_QUERY_LIMIT = 5);");
        ddl(R"(CREATE RESOURCE POOL CLASSIFIER seed WITH (RESOURCE_POOL = "default", RANK = 99);)");

        TVector<TPoolDrainResult> results;
        const auto barrier = runtime.Register(CreatePoolDrainBarrier("/Root", "/Root", "reporting", 42,
            [&](TPoolDrainResult result) { results.push_back(std::move(result)); }));
        runtime.EnableScheduleForActor(barrier);
        IEventHandle::TPtr delayed;
        auto holdResult = runtime.AddObserver([&](auto& ev) {
            if (ev->Recipient == barrier && ev->GetTypeRewrite() >= EventSpaceBegin(TEvents::ES_PRIVATE)
                && ev->GetTypeRewrite() < EventSpaceEnd(TEvents::ES_PRIVATE))
            {
                delayed = std::move(ev);
            }
        });
        runtime.WaitFor("committed pool drop token", [&] { return bool(delayed); }, FUTURE_WAIT_TIMEOUT);
        holdResult.Remove();
        runtime.WaitFor("pool drop timeout", [&] { return !results.empty(); }, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT_STRING_CONTAINS(results.front().Error, "Timed out");

        ui64 expectedToken = 42;
        bool failedFirstDelete = false;
        TActorId deleteRequester;
        bool deleted = false;
        auto failDelete = runtime.AddObserver<NKqp::TEvKqp::TEvQueryRequest>([&](auto& ev) {
            const auto& query = ev->Get()->GetQuery();
            if (!query.Contains("DELETE FROM") || !query.Contains("resource_pool_classifiers_pool_drops")) {
                return;
            }
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->GetYdbParameters().at("$token").value().uint64_value(), expectedToken);
            if (!failedFirstDelete) {
                failedFirstDelete = true;
                auto response = MakeHolder<NKqp::TEvKqp::TEvQueryResponse>();
                response->Record.SetYdbStatus(Ydb::StatusIds::ABORTED);
                runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, response.Release(), 0, ev->Cookie));
                ev.Reset();
            } else if (!deleteRequester) {
                deleteRequester = ev->Sender;
            }
        });
        auto observeDelete = runtime.AddObserver<NKqp::TEvKqp::TEvQueryResponse>([&](auto& ev) {
            if (deleteRequester && ev->Recipient == deleteRequester && ev->Get()->Record.GetYdbStatus() == Ydb::StatusIds::SUCCESS) {
                deleted = true;
            }
        });
        runtime.Send(delayed.Release(), 0, true);
        runtime.WaitFor("retried pool drop token cleanup", [&] { return deleted; }, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(failedFirstDelete);

        expectedToken = 43;
        failedFirstDelete = false;
        deleteRequester = {};
        deleted = false;
        auto acquired = NThreading::NewPromise<TPoolDrainResult>();
        const auto retryBarrier = runtime.Register(CreatePoolDrainBarrier("/Root", "/Root", "reporting", expectedToken,
            [acquired](TPoolDrainResult result) mutable { acquired.SetValue(std::move(result)); }));
        runtime.EnableScheduleForActor(retryBarrier);
        const auto ready = runtime.WaitFuture(acquired.GetFuture(), FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL(ready.Error, "");
        UNIT_ASSERT(ready.PathId);
        ui32 callbacks = 0;
        const auto release = runtime.Register(CreateReleasePoolDrop("/Root", "reporting", expectedToken, [&] {
            UNIT_ASSERT(deleted);
            ++callbacks;
        }));
        runtime.EnableScheduleForActor(release);
        runtime.WaitFor("confirmed drop cleanup", [&] { return callbacks != 0; }, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(failedFirstDelete);
        ddl(R"(CREATE RESOURCE POOL CLASSIFIER reports WITH (RESOURCE_POOL = "reporting", RANK = 90);)");
        UNIT_ASSERT_VALUES_EQUAL(callbacks, 1);
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);
    }

    Y_UNIT_TEST(DelayedDropDoesNotDeleteRecreatedPool) {
        auto setup = CreateSetup();
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, CreateRequest()), "");
        const TString create = "CREATE RESOURCE POOL reporting WITH (CONCURRENT_QUERY_LIMIT = 5);";
        setup->ExecuteSchemeQuery(create);
        const auto first = DrainPool(*setup, 42);
        UNIT_ASSERT_VALUES_EQUAL(first.Error, "");
        UNIT_ASSERT(first.PathId);

        auto delayed = std::make_unique<TEvTxUserProxy::TEvProposeTransaction>();
        delayed->Record.SetDatabaseName("/Root");
        auto& request = *delayed->Record.MutableTransaction()->MutableModifyScheme();
        request.SetWorkingDir("/Root/.metadata/workload_manager/pools");
        request.SetOperationType(NKikimrSchemeOp::ESchemeOpDropResourcePool);
        request.MutableDrop()->SetName("reporting");
        UNIT_ASSERT(first.BindDrop(request));
        UNIT_ASSERT_VALUES_EQUAL(request.GetDrop().GetId(), first.PathId.LocalPathId);
        UNIT_ASSERT_VALUES_EQUAL(request.GetApplyIf(0).GetPathOwnerId(), first.PathId.OwnerId);
        UNIT_ASSERT_VALUES_EQUAL(request.GetApplyIf(0).GetPathId(), first.PathId.LocalPathId);

        TPublisherTestQuery::Run(*setup, TPublisherTestQuery::EAction::ExpireDropAttempt);
        setup->ExecuteSchemeQuery("DROP RESOURCE POOL reporting;");
        setup->ExecuteSchemeQuery(create);
        setup->ExecuteSchemeQuery(R"(CREATE RESOURCE POOL CLASSIFIER reports WITH (RESOURCE_POOL = "reporting", RANK = 90);)");
        auto* runtime = setup->GetRuntime();
        const auto edge = runtime->AllocateEdgeActor();
        runtime->Send(new IEventHandle(MakeTxProxyID(), edge, delayed.release()));
        const auto reply = runtime->GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransactionStatus>(edge, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_UNEQUAL(reply->Get()->Record.GetStatus(), TEvTxUserProxy::TResultStatus::ExecInProgress);
        UNIT_ASSERT_VALUES_UNEQUAL(reply->Get()->Record.GetStatus(), TEvTxUserProxy::TResultStatus::ExecComplete);
        const auto current = setup->Navigate(".metadata/workload_manager/pools/reporting");
        const auto& pool = current->ResultSet.at(0).ResourcePoolInfo;
        UNIT_ASSERT(pool);
        UNIT_ASSERT(TPathId::FromProto(pool->Description.GetPathId()) != first.PathId);
    }

    Y_UNIT_TEST(MissingPoolDoesNotProduceAnUnguardedDrop) {
        auto setup = CreateSetup();
        const auto missing = DrainPool(*setup, 42);
        UNIT_ASSERT(missing.Missing);
        UNIT_ASSERT_STRING_CONTAINS(missing.Error, "does not exist");
        NKikimrSchemeOp::TModifyScheme request;
        request.MutableDrop()->SetName("reporting");
        UNIT_ASSERT(!missing.BindDrop(request));
        setup->ExecuteSchemeQuery("DROP RESOURCE POOL reporting;", NYdb::EStatus::SCHEME_ERROR, "does not exist");

        auto* runtime = setup->GetRuntime();
        TResourcePoolManager::TExternalModificationContext context;
        context.SetDatabase("/Root");
        context.SetDatabaseId("/Root");
        context.SetActorSystem(runtime->GetAnyNodeActorSystem());
        NKqpProto::TKqpSchemeOperation operation;
        auto& drop = *operation.MutableDropResourcePool();
        drop.SetOperationType(NKikimrSchemeOp::ESchemeOpDropResourcePool);
        drop.SetWorkingDir("/Root/.metadata/workload_manager/pools");
        drop.MutableDrop()->SetName("reporting");
        drop.SetSuccessOnNotExist(true);
        TResourcePoolManager manager;
        const auto result = manager.ExecutePrepared(operation, runtime->GetNodeId(), nullptr, context);
        UNIT_ASSERT_C(result.GetValue(FUTURE_WAIT_TIMEOUT).IsSuccess(), result.GetValue().GetErrorMessage());
    }

    Y_UNIT_TEST(DropsPoolBeforeFirstClassifier) {
        auto setup = CreateSetup();
        setup->ExecuteSchemeQuery("CREATE RESOURCE POOL reporting WITH (CONCURRENT_QUERY_LIMIT = 5);");
        setup->ExecuteSchemeQuery("ALTER RESOURCE POOL reporting SET (CONCURRENT_QUERY_LIMIT = 6);");
        setup->ExecuteSchemeQuery("DROP RESOURCE POOL reporting;");
        setup->ExecuteSchemeQuery("DROP RESOURCE POOL reporting;", NYdb::EStatus::SCHEME_ERROR, "does not exist");
    }

    Y_UNIT_TEST(RejectsFirstClassifierDuringPoolDrop) {
        auto setup = CreateSetup();
        setup->ExecuteSchemeQuery("CREATE RESOURCE POOL reporting WITH (CONCURRENT_QUERY_LIMIT = 5);");
        const auto drain = DrainPool(*setup, 42);
        UNIT_ASSERT_VALUES_EQUAL(drain.Error, "");
        UNIT_ASSERT(drain.PathId);

        const TString create = R"(CREATE RESOURCE POOL CLASSIFIER reports WITH (RESOURCE_POOL = "reporting", RANK = 90);)";
        const auto result = setup->ExecuteQuery(create, TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID));
        UNIT_ASSERT_VALUES_UNEQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Cannot attach classifier while resource pool drop is in progress");

        auto released = NThreading::NewPromise<void>();
        setup->GetRuntime()->Register(CreateReleasePoolDrop("/Root", "reporting", 42, [released]() mutable { released.SetValue(); }));
        released.GetFuture().GetValue(FUTURE_WAIT_TIMEOUT);
        setup->ExecuteSchemeQuery(create);
        UNIT_ASSERT_STRING_CONTAINS(DrainPool(*setup, 43).Error, "A classifier still references the resource pool");
    }

    Y_UNIT_TEST(PoolDropWithoutSchemeObjectEvents) {
        auto setup = TYdbSetupSettings().Create();
        setup->ExecuteSchemeQuery("CREATE RESOURCE POOL reporting WITH (CONCURRENT_QUERY_LIMIT = 5);");
        setup->ExecuteSchemeQuery("DROP RESOURCE POOL reporting;");
        setup->ExecuteSchemeQuery("DROP RESOURCE POOL reporting;", NYdb::EStatus::SCHEME_ERROR, "does not exist");
    }

    Y_UNIT_TEST(ChecksTopicIdentityBeforeWaitingForOldPool) {
        auto setup = CreateSetup();
        TSampleQueries::CheckSuccess(setup->ExecuteQuery("CREATE TOPIC `.metadata/scheme_object_events`;"));
        auto* runtime = setup->GetRuntime();
        const auto edge = runtime->AllocateEdgeActor();
        runtime->Register(NSchemeObjectEvents::CreateEventSender(edge, 17, "/Root/.metadata/scheme_object_events",
            {{1, "stale"}}, TPathId(17, 7), {TPathId(17, 1), TPathId(17, 2)}));
        UNIT_ASSERT(runtime->GrabEdgeEvent<NSchemeObjectEvents::TEvSchemeObjectEvents::TEvTopicReplaced>(edge, FUTURE_WAIT_TIMEOUT));
    }

    Y_UNIT_TEST(BlockedDatabasesDoNotPreventPublicationOrPoolDrop) {
        auto setup = CreateSetup();
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, CreateRequest()), "");
        TPublisherTestQuery::Run(*setup, TPublisherTestQuery::EAction::SeedUnavailableDatabases);
        TSampleQueries::CheckSuccess(setup->ExecuteQuery("CREATE TOPIC `.metadata/scheme_object_events`;"));
        setup->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL reporting WITH (CONCURRENT_QUERY_LIMIT = 5);
            CREATE RESOURCE POOL CLASSIFIER reports WITH (RESOURCE_POOL = "reporting", RANK = 90);
        )");
        setup->WaitForClassifierPropagation();
        setup->ExecuteSchemeQuery(R"(ALTER RESOURCE POOL CLASSIFIER reports SET (RESOURCE_POOL = "default");)");
        setup->WaitForClassifierPropagation();
        setup->ExecuteSchemeQuery("DROP RESOURCE POOL reporting;");
        TPublisherTestQuery::Run(*setup, TPublisherTestQuery::EAction::CheckPublication);
    }

    Y_UNIT_TEST(LocalChangeRevokesOwnership) {
        auto setup = CreateSetup();
        auto request = CreateRequest();
        UNIT_ASSERT_VALUES_EQUAL(Replay(*setup, request), "");
        CheckRank(*setup, 43);
        setup->ExecuteSchemeQuery("ALTER RESOURCE POOL CLASSIFIER replicated SET (RANK = 87);");
        request.MutableEvent()->SetSeqNo(2);
        request.MutableEvent()->MutableResourcePoolClassifierDropped()->SetName("replicated");
        UNIT_ASSERT_STRING_CONTAINS(Replay(*setup, request), "unowned");
        CheckRank(*setup, 87);
    }
}

}
