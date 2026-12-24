LIBRARY()

SRCS(
    ddl_forwarder.cpp
    journal/ddl_intent.cpp
    journal/ddl_intent_repository.cpp
    journal/ddl_object.cpp
    journal/ddl_outcome.cpp
    journal/ddl_queue.cpp
    journal/ddl_recorder.cpp
    journal/journal_controls.cpp
    journal/journal_repository.cpp
    journal/object_change.cpp
    journal/resync_list.cpp
    journal/resync_objects.cpp
    journal/resync_tx_event.cpp
    journal/scheme_reader.cpp
    tablet.cpp
    tablet_journals.cpp
    tablet_resync.cpp
    tx_init.cpp
    tx_open_journal.cpp
    tx_read_tx_events.cpp
    tx_record_ddl.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/control/lib
    ydb/core/engine/minikql
    ydb/core/protos
    ydb/core/scheme
    ydb/core/tablet_flat
    ydb/core/tx
    ydb/core/tx/ddl_gateway/protos
    ydb/core/tx/ddl_gateway/public
    ydb/core/tx/replication/scheme_events
    ydb/core/tx/scheme_cache
    ydb/core/tx/schemeshard
    ydb/core/util
    ydb/library/actors/async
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
    journal/ut
    ut
    ut_event_delivery
)
