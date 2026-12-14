UNITTEST_FOR(ydb/core/journal)

SIZE(SMALL)

PEERDIR(
    ydb/core/journal
    yql/essentials/public/udf/service/stub
    yql/essentials/sql/pg_dummy
)

SRCS(
    events_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
