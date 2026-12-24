YQL_LIBRARY()

SRCS(
    clients/schemeshard.cpp
    clients/tablet_call.cpp
    controls.cpp
    dispatcher.cpp
    handlers/changefeed.cpp
    handlers/coordination_node.cpp
    handlers/directory.cpp
    handlers/external_data_source.cpp
    handlers/external_table.cpp
    handlers/index.cpp
    handlers/replication.cpp
    handlers/resource_pool.cpp
    handlers/secret.cpp
    handlers/sequence.cpp
    handlers/streaming_query.cpp
    handlers/table.cpp
    handlers/topic.cpp
    handlers/view.cpp
    operation_rules.cpp
    replication_source/event_numbering.cpp
    replication_source/replication_source.cpp
    replication_source/scheme_events_sender.cpp
    replication_source/topic_writer.cpp
    tx_event_objects.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/control/lib
    ydb/core/kqp/common/simple
    ydb/core/kqp/gateway/behaviour/streaming_query/common
    ydb/core/persqueue/writer
    ydb/core/protos
    ydb/core/scheme/protos
    ydb/core/tablet
    ydb/core/tx/replication/scheme_events/proto
    ydb/core/tx/scheme_cache
    ydb/core/tx/schemeshard
    ydb/core/tx/schemeshard/generated
    ydb/core/util
    ydb/library/actors/async
    ydb/library/actors/core
    ydb/library/services
    ydb/public/api/protos
)

END()

RECURSE(
    proto
)

RECURSE_FOR_TESTS(
    ut
)
