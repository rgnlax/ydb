#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/services/workload_manager/metadata_subscription/resource_pool_classifier/scheme_events.h>
#include <ydb/services/workload_manager/ut/common/workload_service_ut_common.h>

namespace NKikimr::NWorkloadManager {

namespace {

using TRequest = NKikimrSchemeObjectEvents::TApplyClassifier;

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

TString Replay(IYdbSetup& setup, const TRequest& request) {
    auto promise = NThreading::NewPromise<TString>();
    setup.GetRuntime()->Register(new TApplyTestClassifier(request, promise));
    return promise.GetFuture().GetValue(FUTURE_WAIT_TIMEOUT);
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

TRequest CreateRequest() {
    TRequest request;
    request.SetDatabase("/Root");
    request.SetDatabaseId("/Root");
    request.MutableReplication()->SetOwnerId(19);
    request.MutableReplication()->SetLocalId(24);
    auto& event = *request.MutableEvent();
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
