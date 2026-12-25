#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/replication/scheme_events/clients/call_result.h>
#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>

#include <util/generic/vector.h>
#include <util/system/types.h>

#include <variant>

namespace NKikimr::NReplication::NSchemeEvents {

struct TNumberedEvent {
    ui64 SeqNo = 0;
    NKikimrReplicationSchemeEvents::TEvent Event;
};

using TNumberEventsResult = std::variant<TVector<TNumberedEvent>, TError>;

ui64 MakeEventSeqNo(ui64 txEventSeqNo, size_t objectIndex, NKikimrReplicationSchemeEvents::EEventType eventType);

ui64 GetTxEventSeqNo(ui64 eventSeqNo);

TNumberEventsResult NumberEvents(
    const NKikimrScheme::TTxEvent& txEvent,
    TVector<NKikimrReplicationSchemeEvents::TEvent> events,
    ui64 firstObjectIndex = 0);

}
