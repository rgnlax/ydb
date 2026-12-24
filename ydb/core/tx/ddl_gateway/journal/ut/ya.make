UNITTEST()

SIZE(SMALL)

PEERDIR(
    library/cpp/testing/unittest
    ydb/core/testlib/default
    ydb/core/tx/ddl_gateway
    ydb/core/tx/replication/scheme_events
)

SRCS(
    ddl_intent_ut.cpp
    ddl_object_ut.cpp
    ddl_outcome_ut.cpp
    ddl_queue_ut.cpp
    resync_list_ut.cpp
    resync_tx_event_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
