#include "login.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::EEntityType;
using NKikimrReplicationSchemeEvents::EEventType;
using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrSchemeOp::TAlterLogin;
using NKikimrScheme::TTxEvent;

TEvent MakeSidEvent(
    const TTxEvent& txEvent,
    const TString& sid,
    EEntityType entityType,
    EEventType eventType)
{
    TEvent event;
    event.SetEventType(eventType);
    auto& entity = *event.MutableEntity();
    entity.SetId(TStringBuilder() << MakeEntityId(txEvent.GetDatabase().GetPathId()) << "/" << sid);
    entity.SetType(entityType);
    return event;
}

TEvent MakeUserEvent(const TTxEvent& txEvent, const TString& user, EEventType eventType) {
    return MakeSidEvent(txEvent, user, NKikimrReplicationSchemeEvents::ENTITY_TYPE_USER, eventType);
}

TEvent MakeGroupEvent(const TTxEvent& txEvent, const TString& group, EEventType eventType) {
    return MakeSidEvent(txEvent, group, NKikimrReplicationSchemeEvents::ENTITY_TYPE_GROUP, eventType);
}

TEvent MakeUserCreated(const TTxEvent& txEvent, const NKikimrSchemeOp::TLoginCreateUser& user) {
    auto event = MakeUserEvent(txEvent, user.GetUser(), NKikimrReplicationSchemeEvents::USER_CREATED);
    auto& created = *event.MutableUserCreated();
    created.SetName(user.GetUser());
    *created.MutableDatabase() = MakeDatabaseRef(txEvent);
    created.MutableDefinition()->SetCanLogin(user.GetCanLogin());
    return event;
}

TEvent MakeUserAltered(const TTxEvent& txEvent, const NKikimrSchemeOp::TLoginModifyUser& user) {
    auto event = MakeUserEvent(txEvent, user.GetUser(), NKikimrReplicationSchemeEvents::USER_ALTERED);
    auto& altered = *event.MutableUserAltered();
    altered.SetName(user.GetUser());
    *altered.MutableDatabase() = MakeDatabaseRef(txEvent);
    altered.MutableChanges()->SetCanLogin(user.GetCanLogin());
    return event;
}

TEvent MakeUserDropped(const TTxEvent& txEvent, const TString& user) {
    auto event = MakeUserEvent(txEvent, user, NKikimrReplicationSchemeEvents::USER_DROPPED);
    auto& dropped = *event.MutableUserDropped();
    dropped.SetName(user);
    *dropped.MutableDatabase() = MakeDatabaseRef(txEvent);
    return event;
}

TEvent MakeGroupCreated(const TTxEvent& txEvent, const TString& group) {
    auto event = MakeGroupEvent(txEvent, group, NKikimrReplicationSchemeEvents::GROUP_CREATED);
    auto& created = *event.MutableGroupCreated();
    created.SetName(group);
    *created.MutableDatabase() = MakeDatabaseRef(txEvent);
    return event;
}

template <typename TMembership>
TEvent MakeGroupAltered(const TTxEvent& txEvent, const TMembership& membership, bool isAdded) {
    auto event = MakeGroupEvent(txEvent, membership.GetGroup(), NKikimrReplicationSchemeEvents::GROUP_ALTERED);
    auto& altered = *event.MutableGroupAltered();
    altered.SetName(membership.GetGroup());
    *altered.MutableDatabase() = MakeDatabaseRef(txEvent);
    altered.MutableChanges()->SetMember(membership.GetMember());
    altered.MutableChanges()->SetAdd(isAdded);
    return event;
}

TEvent MakeGroupRenamed(const TTxEvent& txEvent, const NKikimrSchemeOp::TLoginRenameGroup& rename) {
    auto event = MakeGroupEvent(txEvent, rename.GetNewName(), NKikimrReplicationSchemeEvents::GROUP_RENAMED);
    auto& renamed = *event.MutableGroupRenamed();
    renamed.SetName(rename.GetGroup());
    renamed.SetNewName(rename.GetNewName());
    *renamed.MutableDatabase() = MakeDatabaseRef(txEvent);
    return event;
}

TEvent MakeGroupDropped(const TTxEvent& txEvent, const TString& group) {
    auto event = MakeGroupEvent(txEvent, group, NKikimrReplicationSchemeEvents::GROUP_DROPPED);
    auto& dropped = *event.MutableGroupDropped();
    dropped.SetName(group);
    *dropped.MutableDatabase() = MakeDatabaseRef(txEvent);
    return event;
}

bool HasPassword(const TTxEvent& txEvent) {
    if (txEvent.GetIsResync()) {
        return txEvent.GetModifyScheme().GetAlterLogin().HasCreateUser();
    }
    return AnyOf(txEvent.GetClearedFields(), [](const TString& field) {
        return field.StartsWith("AlterLogin.") && field.EndsWith("Password");
    });
}

}

THandleResult HandleAlterLogin(const TTxEvent& txEvent) {
    THandledTxEvent handled;
    if (HasPassword(txEvent)) {
        handled.NotSupportedChanges.push_back("a password is never published");
    }

    const auto& login = txEvent.GetModifyScheme().GetAlterLogin();
    switch (login.GetAlterCase()) {
        case TAlterLogin::kCreateUser:
            handled.Events.push_back(MakeUserCreated(txEvent, login.GetCreateUser()));
            break;
        case TAlterLogin::kModifyUser:
            if (login.GetModifyUser().HasCanLogin()) {
                handled.Events.push_back(MakeUserAltered(txEvent, login.GetModifyUser()));
            }
            break;
        case TAlterLogin::kRemoveUser:
            handled.Events.push_back(MakeUserDropped(txEvent, login.GetRemoveUser().GetUser()));
            break;
        case TAlterLogin::kCreateGroup:
            handled.Events.push_back(MakeGroupCreated(txEvent, login.GetCreateGroup().GetGroup()));
            break;
        case TAlterLogin::kAddGroupMembership:
            handled.Events.push_back(MakeGroupAltered(txEvent, login.GetAddGroupMembership(), true));
            break;
        case TAlterLogin::kRemoveGroupMembership:
            handled.Events.push_back(MakeGroupAltered(txEvent, login.GetRemoveGroupMembership(), false));
            break;
        case TAlterLogin::kRenameGroup:
            handled.Events.push_back(MakeGroupRenamed(txEvent, login.GetRenameGroup()));
            break;
        case TAlterLogin::kRemoveGroup:
            handled.Events.push_back(MakeGroupDropped(txEvent, login.GetRemoveGroup().GetGroup()));
            break;
        case TAlterLogin::ALTER_NOT_SET:
            handled.NotSupportedChanges.push_back("a change of users is unknown to this version");
            break;
    }
    return handled;
}

}
