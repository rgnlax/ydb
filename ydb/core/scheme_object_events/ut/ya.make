UNITTEST_FOR(ydb/core/scheme_object_events)

SIZE(SMALL)

PEERDIR(
    ydb/core/kqp/common/events
    ydb/core/persqueue/common
    ydb/core/persqueue/public
    ydb/core/scheme_object_events
    yql/essentials/public/udf/service/stub
    yql/essentials/sql/pg_dummy
)

SRCS(
    events_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
