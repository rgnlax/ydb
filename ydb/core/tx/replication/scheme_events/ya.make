YQL_LIBRARY()

SRCS(
    dispatcher.cpp
    handlers/resource_pool.cpp
    handlers/table.cpp
    operation_rules.cpp
    tx_event_objects.cpp
)

PEERDIR(
    ydb/core/kqp/common/simple
    ydb/core/protos
    ydb/core/scheme/protos
    ydb/core/tx/replication/scheme_events/proto
    ydb/core/tx/schemeshard
    ydb/core/tx/schemeshard/generated
    ydb/library/actors/async
    ydb/library/actors/core
    ydb/library/services
    ydb/public/api/protos
)

END()

RECURSE(
    proto
)
