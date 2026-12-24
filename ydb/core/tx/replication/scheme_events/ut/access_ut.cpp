#include "mocks.h"

#include <ydb/library/aclib/aclib.h>

#include <google/protobuf/descriptor.h>

namespace NKikimr::NReplication::NSchemeEvents {

using namespace NTesting;

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrScheme::TTxEvent;

const TString User = "alice";
const TString Group = "readers";

TString MakeDiffAcl() {
    NACLib::TDiffACL diff;
    diff.AddAccess(NACLib::EAccessType::Allow, NACLib::SelectRow, User);
    return diff.SerializeAsString();
}

TString MakeAcl() {
    NACLib::TACL acl;
    acl.AddAccess(NACLib::EAccessType::Allow, NACLib::SelectRow, User);
    acl.AddAccess(NACLib::EAccessType::Allow, NACLib::DescribeSchema, Group);
    return acl.SerializeAsString();
}

TTxEvent MakeModifyAclTxEvent(const TString& path, NKikimrSchemeOp::EPathType pathType) {
    auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpModifyACL);
    auto& object = AddObject(txEvent, 42, path, pathType, NSchemeShard::TxInvalid);
    object.SetOwner("bob");
    object.SetACL(MakeAcl());
    return txEvent;
}

TTxEvent MakeAlterLoginTxEvent() {
    auto txEvent = MakeTxEvent(7, NKikimrSchemeOp::ESchemeOpAlterLogin);
    AddObject(txEvent, 1, DatabasePath, NKikimrSchemeOp::EPathTypeSubDomain, NSchemeShard::TxInvalid);
    return txEvent;
}

TEvent HandleSingleEvent(const TTxEvent& txEvent) {
    const auto handled = HandleSuccessfully(txEvent);
    UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 1u);
    UNIT_ASSERT(handled.NotSupportedChanges.empty());
    return handled.Events[0];
}

}

Y_UNIT_TEST_SUITE(TAccessEventsTest) {
    Y_UNIT_TEST(ShouldPublishDiffAndFullListWhenGrantsAreAltered) {
        // given
        auto txEvent = MakeModifyAclTxEvent(TablePath, NKikimrSchemeOp::EPathTypeTable);
        txEvent.MutableModifyScheme()->MutableModifyACL()->SetDiffACL(MakeDiffAcl());

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        UNIT_ASSERT(event.GetEventType() == NKikimrReplicationSchemeEvents::GRANTS_ALTERED);
        UNIT_ASSERT(event.GetEntity().GetType() == NKikimrReplicationSchemeEvents::ENTITY_TYPE_TABLE);
        UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetId(), "41:42");
        UNIT_ASSERT_VALUES_EQUAL(event.GetGrantsAltered().GetName(), "orders");
        const auto& changes = event.GetGrantsAltered().GetChanges();
        UNIT_ASSERT_VALUES_EQUAL(changes.GetDiff().DiffACESize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(changes.GetDiff().GetDiffACE(0).GetACE().GetSID(), User);
        UNIT_ASSERT_VALUES_EQUAL(changes.GetAcl().ACESize(), 2u);
    }

    Y_UNIT_TEST(ShouldPublishTwoNumberedEventsWhenGrantsAndOwnerAreAltered) {
        // given
        auto txEvent = MakeModifyAclTxEvent(TablePath, NKikimrSchemeOp::EPathTypeTable);
        txEvent.MutableModifyScheme()->MutableModifyACL()->SetDiffACL(MakeDiffAcl());
        txEvent.MutableModifyScheme()->MutableModifyACL()->SetNewOwner("bob");

        // when
        const auto numbered = NumberEvents(txEvent, HandleSuccessfully(txEvent).Events);

        // then
        UNIT_ASSERT(std::holds_alternative<TVector<TNumberedEvent>>(numbered));
        const auto& events = std::get<TVector<TNumberedEvent>>(numbered);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2u);
        UNIT_ASSERT(events[0].Event.HasGrantsAltered());
        UNIT_ASSERT_VALUES_EQUAL(events[1].Event.GetOwnerAltered().GetChanges().GetOwner(), "bob");
        UNIT_ASSERT_LT(events[0].SeqNo, events[1].SeqNo);
    }

    Y_UNIT_TEST(ShouldPublishDatabaseEventsWhenObjectIsDatabase) {
        // given
        auto txEvent = MakeModifyAclTxEvent(DatabasePath, NKikimrSchemeOp::EPathTypeSubDomain);
        txEvent.MutableModifyScheme()->MutableModifyACL()->SetDiffACL(MakeDiffAcl());
        txEvent.MutableModifyScheme()->MutableModifyACL()->SetNewOwner("bob");

        // when
        const auto numbered = NumberEvents(txEvent, HandleSuccessfully(txEvent).Events);

        // then
        UNIT_ASSERT(std::holds_alternative<TVector<TNumberedEvent>>(numbered));
        const auto& events = std::get<TVector<TNumberedEvent>>(numbered);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(events[0].Event.GetEntity().GetId(), "40:9");
        UNIT_ASSERT_VALUES_EQUAL(events[0].Event.GetDatabaseGrantsAltered().GetName(), "Root");
        UNIT_ASSERT_VALUES_EQUAL(events[1].Event.GetDatabaseOwnerAltered().GetChanges().GetOwner(), "bob");
    }

    Y_UNIT_TEST(ShouldPublishRecordedOwnerWhenItDiffersFromRequest) {
        // given
        auto txEvent = MakeModifyAclTxEvent(TablePath, NKikimrSchemeOp::EPathTypeTable);
        txEvent.MutableModifyScheme()->MutableModifyACL()->SetNewOwner("previous");

        // when
        const auto event = HandleSingleEvent(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(event.GetOwnerAltered().GetChanges().GetOwner(), "bob");
    }

    Y_UNIT_TEST(ShouldPublishRecordedPermissionsOfDatabaseInResync) {
        // given
        auto txEvent = MakeModifyAclTxEvent(DatabasePath, NKikimrSchemeOp::EPathTypeDir);
        txEvent.MutableObjects(0)->SetACL(TString());
        txEvent.SetIsResync(true);

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 2u);
        const auto& changes = handled.Events[0].GetDatabaseGrantsAltered().GetChanges();
        UNIT_ASSERT(!changes.HasDiff());
        UNIT_ASSERT(changes.HasAcl());
        UNIT_ASSERT_VALUES_EQUAL(changes.GetAcl().ACESize(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(handled.Events[1].GetDatabaseOwnerAltered().GetChanges().GetOwner(), "bob");
    }

    Y_UNIT_TEST(ShouldPublishPermissionsInsideCreatedEvents) {
        // given
        auto txEvent = MakeCreateIndexedTableTxEvent(7);
        auto& directory = AddObject(
            txEvent, 41, "/Root/dir", NKikimrSchemeOp::EPathTypeDir, NSchemeShard::TxMkDir);
        directory.SetOwner("carol");
        directory.SetACL(TString());
        txEvent.MutableObjects(0)->SetOwner("bob");
        txEvent.MutableObjects(0)->SetACL(MakeAcl());

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.NotSupportedChanges.empty());
        UNIT_ASSERT_VALUES_EQUAL(handled.Events.size(), 3u);
        const auto& table = handled.Events[0].GetTableCreated().GetPermissions();
        UNIT_ASSERT_VALUES_EQUAL(table.GetOwner(), "bob");
        UNIT_ASSERT_VALUES_EQUAL(table.GetAcl().ACESize(), 2u);
        UNIT_ASSERT(!handled.Events[1].GetIndexCreated().HasPermissions());
        const auto& created = handled.Events[2].GetDirectoryCreated().GetPermissions();
        UNIT_ASSERT_VALUES_EQUAL(created.GetOwner(), "carol");
        UNIT_ASSERT(created.HasAcl());
    }

    Y_UNIT_TEST(ShouldHavePermissionsInEveryCreatedEventOfObject) {
        // given
        const auto* types = NKikimrReplicationSchemeEvents::EEventType_descriptor();
        const auto* fields = NKikimrReplicationSchemeEvents::TEvent::descriptor();

        // when
        TVector<TString> withoutPermissions;
        for (int index = 0; index < types->value_count(); ++index) {
            const TString name(types->value(index)->name());
            const auto* payload = fields->FindFieldByNumber(types->value(index)->number());
            if (name.EndsWith("_CREATED") && !payload->message_type()->FindFieldByName("Permissions")) {
                withoutPermissions.push_back(name);
            }
        }

        // then
        UNIT_ASSERT_VALUES_EQUAL(withoutPermissions.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(withoutPermissions[0], "USER_CREATED");
        UNIT_ASSERT_VALUES_EQUAL(withoutPermissions[1], "GROUP_CREATED");
    }

    Y_UNIT_TEST(ShouldPublishNothingWhenObjectBelongsToService) {
        // given
        auto txEvent = MakeModifyAclTxEvent("/Root/.metadata/dir", NKikimrSchemeOp::EPathTypeDir);
        txEvent.MutableModifyScheme()->MutableModifyACL()->SetNewOwner("bob");

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT(handled.NotSupportedChanges.empty());
    }

    Y_UNIT_TEST(ShouldReportNotSupportedWhenPermissionsCannotBePublished) {
        // given
        auto columnTable = MakeModifyAclTxEvent("/Root/olap", NKikimrSchemeOp::EPathTypeColumnTable);
        columnTable.MutableModifyScheme()->MutableModifyACL()->SetNewOwner("bob");
        auto withoutAcl = MakeModifyAclTxEvent(TablePath, NKikimrSchemeOp::EPathTypeTable);
        withoutAcl.MutableModifyScheme()->MutableModifyACL()->SetDiffACL(MakeDiffAcl());
        withoutAcl.MutableObjects(0)->ClearACL();

        // when
        const auto columnTableHandled = HandleSuccessfully(columnTable);
        const auto withoutAclHandled = HandleSuccessfully(withoutAcl);

        // then
        UNIT_ASSERT(columnTableHandled.Events.empty());
        UNIT_ASSERT_VALUES_EQUAL(columnTableHandled.NotSupportedChanges.size(), 1u);
        UNIT_ASSERT(withoutAclHandled.Events.empty());
        UNIT_ASSERT_VALUES_EQUAL(withoutAclHandled.NotSupportedChanges.size(), 1u);
    }

    Y_UNIT_TEST(ShouldPublishNameAndLoginWhenUserIsCreatedAlteredAndDropped) {
        // given
        auto create = MakeAlterLoginTxEvent();
        create.MutableModifyScheme()->MutableAlterLogin()->MutableCreateUser()->SetUser(User);
        auto alter = MakeAlterLoginTxEvent();
        alter.MutableModifyScheme()->MutableAlterLogin()->MutableModifyUser()->SetUser(User);
        alter.MutableModifyScheme()->MutableAlterLogin()->MutableModifyUser()->SetCanLogin(false);
        auto drop = MakeAlterLoginTxEvent();
        drop.MutableModifyScheme()->MutableAlterLogin()->MutableRemoveUser()->SetUser(User);

        // when
        const auto created = HandleSingleEvent(create);
        const auto altered = HandleSingleEvent(alter);
        const auto dropped = HandleSingleEvent(drop);

        // then
        UNIT_ASSERT(created.GetEntity().GetType() == NKikimrReplicationSchemeEvents::ENTITY_TYPE_USER);
        UNIT_ASSERT_VALUES_EQUAL(created.GetEntity().GetId(), "40:9/alice");
        UNIT_ASSERT(!created.GetEntity().HasPath());
        UNIT_ASSERT_VALUES_EQUAL(created.GetUserCreated().GetName(), User);
        UNIT_ASSERT_VALUES_EQUAL(created.GetUserCreated().GetDatabase().GetId(), "40:9");
        UNIT_ASSERT(created.GetUserCreated().GetDefinition().GetCanLogin());
        UNIT_ASSERT(altered.GetUserAltered().GetChanges().HasCanLogin());
        UNIT_ASSERT(!altered.GetUserAltered().GetChanges().GetCanLogin());
        UNIT_ASSERT_VALUES_EQUAL(dropped.GetUserDropped().GetName(), User);
    }

    Y_UNIT_TEST(ShouldReportPasswordWithoutEventWhenOnlyPasswordIsChanged) {
        // given
        auto txEvent = MakeAlterLoginTxEvent();
        txEvent.MutableModifyScheme()->MutableAlterLogin()->MutableModifyUser()->SetUser(User);
        txEvent.AddClearedFields("AlterLogin.ModifyUser.HashedPassword");

        // when
        const auto handled = HandleSuccessfully(txEvent);

        // then
        UNIT_ASSERT(handled.Events.empty());
        UNIT_ASSERT_VALUES_EQUAL(handled.NotSupportedChanges.size(), 1u);
    }

    Y_UNIT_TEST(ShouldPublishMembersAndNamesWhenGroupIsChanged) {
        // given
        auto create = MakeAlterLoginTxEvent();
        create.MutableModifyScheme()->MutableAlterLogin()->MutableCreateGroup()->SetGroup(Group);
        auto add = MakeAlterLoginTxEvent();
        auto& added = *add.MutableModifyScheme()->MutableAlterLogin()->MutableAddGroupMembership();
        added.SetGroup(Group);
        added.SetMember(User);
        auto remove = MakeAlterLoginTxEvent();
        auto& removed = *remove.MutableModifyScheme()->MutableAlterLogin()->MutableRemoveGroupMembership();
        removed.SetGroup(Group);
        removed.SetMember(User);
        auto rename = MakeAlterLoginTxEvent();
        rename.MutableModifyScheme()->MutableAlterLogin()->MutableRenameGroup()->SetGroup(Group);
        rename.MutableModifyScheme()->MutableAlterLogin()->MutableRenameGroup()->SetNewName("analysts");
        auto drop = MakeAlterLoginTxEvent();
        drop.MutableModifyScheme()->MutableAlterLogin()->MutableRemoveGroup()->SetGroup("analysts");

        // when
        const auto createdEvent = HandleSingleEvent(create);
        const auto addedEvent = HandleSingleEvent(add);
        const auto removedEvent = HandleSingleEvent(remove);
        const auto renamedEvent = HandleSingleEvent(rename);
        const auto droppedEvent = HandleSingleEvent(drop);

        // then
        UNIT_ASSERT_VALUES_EQUAL(createdEvent.GetGroupCreated().GetName(), Group);
        UNIT_ASSERT_VALUES_EQUAL(addedEvent.GetGroupAltered().GetChanges().GetMember(), User);
        UNIT_ASSERT(addedEvent.GetGroupAltered().GetChanges().GetAdd());
        UNIT_ASSERT(!removedEvent.GetGroupAltered().GetChanges().GetAdd());
        UNIT_ASSERT_VALUES_EQUAL(renamedEvent.GetEntity().GetId(), "40:9/analysts");
        UNIT_ASSERT_VALUES_EQUAL(renamedEvent.GetGroupRenamed().GetName(), Group);
        UNIT_ASSERT_VALUES_EQUAL(renamedEvent.GetGroupRenamed().GetNewName(), "analysts");
        UNIT_ASSERT_VALUES_EQUAL(droppedEvent.GetGroupDropped().GetName(), "analysts");
    }

    Y_UNIT_TEST(ShouldNumberEventOfUserWithoutPath) {
        // given
        auto txEvent = MakeAlterLoginTxEvent();
        txEvent.MutableModifyScheme()->MutableAlterLogin()->MutableCreateUser()->SetUser(User);

        // when
        const auto numbered = NumberEvents(txEvent, HandleSuccessfully(txEvent).Events, 5);

        // then
        UNIT_ASSERT(std::holds_alternative<TVector<TNumberedEvent>>(numbered));
        UNIT_ASSERT_VALUES_EQUAL(
            std::get<TVector<TNumberedEvent>>(numbered)[0].SeqNo,
            MakeEventSeqNo(7, 5, NKikimrReplicationSchemeEvents::USER_CREATED));
    }
}

}
