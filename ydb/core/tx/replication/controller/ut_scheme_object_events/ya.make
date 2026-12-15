UNITTEST_FOR(ydb/core/tx/replication/controller)

FORK_SUBTESTS()

SIZE(MEDIUM)

TIMEOUT(600)

PEERDIR(
    ydb/core/tx/replication/service
    ydb/core/tx/replication/ut_helpers
    ydb/core/tx/schemeshard/ut_helpers
    ydb/public/sdk/cpp/src/client/query
    library/cpp/testing/unittest
)

SRCS(
    scheme_object_events_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
