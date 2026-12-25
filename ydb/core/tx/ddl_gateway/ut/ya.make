UNITTEST_FOR(ydb/core/tx/ddl_gateway)

FORK_SUBTESTS()

SIZE(MEDIUM)

IF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:2)
ENDIF()

PEERDIR(
    library/cpp/testing/hook
    library/cpp/testing/unittest
    ydb/core/testlib/pg
    ydb/core/tx/replication/controller
    ydb/core/tx/replication/ut_helpers
    ydb/core/tx/schemeshard/ut_helpers
    ydb/core/wrappers/ut_helpers
    ydb/library/aws_init
    ydb/public/sdk/cpp/src/client/import
    ydb/public/sdk/cpp/src/client/query
    ydb/public/sdk/cpp/src/client/scheme
    ydb/public/sdk/cpp/src/client/table
)

SRCS(
    ddl_gateway_ut.cpp
    ddl_in_flight_ut.cpp
    ddl_journal_restart_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
