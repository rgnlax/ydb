#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/replication/scheme_events/clients/call_result.h>
#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <variant>

namespace NKikimr::NReplication::NSchemeEvents {

struct THandledTxEvent {
    TVector<NKikimrReplicationSchemeEvents::TEvent> Events;
    TVector<TString> NotSupportedChanges;
};

using THandleResult = std::variant<THandledTxEvent, TError>;

using TTxEventHandler = THandleResult (*)(const NKikimrScheme::TTxEvent& txEvent);

}
