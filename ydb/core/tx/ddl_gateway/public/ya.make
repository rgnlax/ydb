LIBRARY()

SRCS(
    client.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/protos
    ydb/core/scheme
    ydb/core/tx
    ydb/core/tx/ddl_gateway/protos
    ydb/library/actors/core
    ydb/library/services
    ydb/library/ydb_issue
)

END()
