UNITTEST_FOR(ydb/core/tx/schemeshard)

FORK_SUBTESTS()

SIZE(MEDIUM)

PEERDIR(
    library/cpp/testing/unittest
    ydb/core/cms/console/events
    ydb/core/kesus/tablet
    ydb/core/persqueue/writer
    ydb/core/scheme_object_events
    ydb/core/testlib/default
    ydb/core/tx
    ydb/core/tx/replication/controller
    ydb/core/tx/schemeshard
    ydb/core/tx/schemeshard/ut_helpers
    ydb/library/aclib
    ydb/public/lib/value
    yql/essentials/public/issue
)

DEFAULT(YDB_EMBEDDED_NBS_ENABLED yes)

IF (OS_LINUX AND YDB_EMBEDDED_NBS_ENABLED)
    CFLAGS(
        -DYDB_EMBEDDED_NBS_ENABLED
    )
    PEERDIR(
        ydb/core/nbs/cloud/blockstore/libs/service
        ydb/core/nbs/cloud/blockstore/libs/storage/api
        ydb/core/nbs/cloud/storage/core/libs/common
    )
ENDIF()

YQL_LAST_ABI_VERSION()

SRCS(
    ut_scheme_object_events.cpp
)

END()
