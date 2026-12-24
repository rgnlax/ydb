LIBRARY()

SRCS(
    ddl_forwarder.cpp
    tablet.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/engine/minikql
    ydb/core/protos
    ydb/core/scheme
    ydb/core/tablet_flat
    ydb/core/tx
    ydb/core/tx/ddl_gateway/protos
    ydb/core/tx/ddl_gateway/public
    ydb/library/actors/core
    ydb/library/services
    ydb/library/ydb_issue
)

END()

RECURSE(
    protos
    public
)

RECURSE_FOR_TESTS(
    ut
)
