#include "directory.h"

#include <ydb/core/kqp/common/simple/temp_tables.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

bool IsServiceRequest(const NKikimrSchemeOp::TModifyScheme& modifyScheme) {
    return modifyScheme.GetInternal()
        && (modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpMkDir
            || modifyScheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpRmDir);
}

bool IsServiceDirectory(const TTxEvent& txEvent, const TTxEventObject& directory) {
    const TString sessions = NKqp::GetSessionDirsBasePath(txEvent.GetDatabase().GetPath());
    const TString systemViews = txEvent.GetDatabase().GetPath() + "/.sys";
    const TString& path = directory.GetPath();
    return IsServiceRequest(txEvent.GetModifyScheme())
        || path == systemViews
        || path == sessions
        || sessions.StartsWith(path + "/")
        || IsTemporaryPath(txEvent, path);
}

TEvent MakeDirectoryEvent(const TTxEventObject& object, NKikimrReplicationSchemeEvents::EEventType type) {
    return MakeEvent(object, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_DIRECTORY);
}

}

TVector<TEvent> MakeCreatedDirectories(const TTxEvent& txEvent) {
    TVector<TEvent> events;
    for (const auto& object : txEvent.GetObjects()) {
        if (HasTxType(object, NSchemeShard::TxMkDir) && !IsServiceDirectory(txEvent, object)) {
            auto& event = events.emplace_back(
                MakeDirectoryEvent(object, NKikimrReplicationSchemeEvents::DIRECTORY_CREATED));
            event.MutableDirectoryCreated()->SetName(GetObjectName(object));
        }
    }
    return events;
}

THandleResult HandleOnlyDirectories(const TTxEvent&) {
    return THandledTxEvent{};
}

THandleResult HandleRemoveDirectory(const TTxEvent& txEvent) {
    THandledTxEvent handled;
    for (const auto& object : txEvent.GetObjects()) {
        if (HasTxType(object, NSchemeShard::TxRmDir) && !IsServiceDirectory(txEvent, object)) {
            auto& event = handled.Events.emplace_back(
                MakeDirectoryEvent(object, NKikimrReplicationSchemeEvents::DIRECTORY_DROPPED));
            event.MutableDirectoryDropped()->SetName(GetObjectName(object));
        }
    }
    return handled;
}

}
