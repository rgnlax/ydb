PROTO_LIBRARY()
PROTOC_FATAL_WARNINGS()

SRCS(
    ddl_gateway.proto
    ddl_journal.proto
)

PEERDIR(
    ydb/core/protos
    ydb/core/scheme/protos
)

EXCLUDE_TAGS(GO_PROTO JAVA_PROTO)

END()
