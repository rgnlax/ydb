PROTO_LIBRARY()
PROTOC_FATAL_WARNINGS()

SRCS(
    ddl_gateway.proto
)

PEERDIR(
    ydb/core/protos
)

EXCLUDE_TAGS(GO_PROTO JAVA_PROTO)

END()
