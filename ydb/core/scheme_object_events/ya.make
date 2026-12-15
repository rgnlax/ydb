LIBRARY()

SRCS(
    column_tables.cpp
    events.cpp
    sender.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/scheme_object_events/protos
    ydb/core/persqueue/writer
    ydb/core/protos
    ydb/core/scheme
    ydb/core/tablet_flat
    ydb/core/tx/scheme_cache
    ydb/library/actors/core
    ydb/library/services
)

END()

RECURSE(
    protos
)

RECURSE_FOR_TESTS(
    ut
)
