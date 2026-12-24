UNITTEST()

SIZE(MEDIUM)

PEERDIR(
    ydb/core/testlib/default
    ydb/core/tx/replication/scheme_events
    ydb/library/aclib
    library/cpp/testing/unittest
)

SRCS(
    access_ut.cpp
    dispatcher_ut.cpp
    event_numbering_ut.cpp
    metadata_ut.cpp
    replication_source_ut.cpp
    table_changes_ut.cpp
    table_objects_ut.cpp
    upserted_events_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
