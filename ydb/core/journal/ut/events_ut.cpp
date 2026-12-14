#include <ydb/core/journal/events.h>
#include <ydb/core/journal/sender.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NJournal {

Y_UNIT_TEST_SUITE(JournalEvents) {

    Y_UNIT_TEST(MakeEventFillsEntityVersionAndChange) {
        NKikimrJournal::TGrantsAltered change;
        auto& ace = *change.MutableDiff()->AddDiffACE();
        ace.SetDiffType(1);
        ace.MutableACE()->SetSID("user1@as");

        const auto event = MakeEvent<NKikimrJournal::TGrantsAltered>(
            TPathKey{TPathId(72075186224037888, 42), "/Root/src/orders"}, 4, change);

        UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetPath().GetPathId().GetOwnerId(), 72075186224037888);
        UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetPath().GetPathId().GetLocalId(), 42);
        UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetPath().GetPath(), "/Root/src/orders");
        UNIT_ASSERT_VALUES_EQUAL(event.GetVersion(), 4);
        UNIT_ASSERT(event.HasGrantsAltered());
        UNIT_ASSERT_VALUES_EQUAL(event.GetGrantsAltered().GetDiff().GetDiffACE(0).GetACE().GetSID(), "user1@as");
    }

    Y_UNIT_TEST(SerializedEventKeepsAllFields) {
        NKikimrJournal::TUserAttributesAltered change;
        auto& attr = *change.AddAttributes();
        attr.SetKey("team");
        attr.SetValue("replication");
        change.AddRemoved("old");

        auto event = MakeEvent<NKikimrJournal::TUserAttributesAltered>(
            TPathKey{TPathId(1, 2), "/Root/src/dir"}, 7, change);
        event.SetProducerId(1);
        event.SetSeqNo(17);

        NKikimrJournal::TEvent parsed;
        UNIT_ASSERT(parsed.ParseFromString(event.SerializeAsString()));

        UNIT_ASSERT_VALUES_EQUAL(parsed.GetProducerId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetSeqNo(), 17);
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetVersion(), 7);
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetUserAttributesAltered().GetAttributes(0).GetValue(), "replication");
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetUserAttributesAltered().GetRemoved(0), "old");
    }

    Y_UNIT_TEST(VersionAxisFollowsEventType) {
        NKikimrJournal::TEvent event;
        UNIT_ASSERT(!GetVersionAxis(event).has_value());

        event.MutableGrantsAltered();
        UNIT_ASSERT(GetVersionAxis(event) == EVersionAxis::Acl);

        event.MutableOwnerAltered();
        UNIT_ASSERT(GetVersionAxis(event) == EVersionAxis::Owner);

        event.MutableUserAttributesAltered();
        UNIT_ASSERT(GetVersionAxis(event) == EVersionAxis::UserAttributes);

        event.MutableDirectoryCreated();
        UNIT_ASSERT(GetVersionAxis(event) == EVersionAxis::Existence);

        event.MutableDirectoryDropped();
        UNIT_ASSERT(GetVersionAxis(event) == EVersionAxis::Existence);
    }

    Y_UNIT_TEST(JournalPathIsUnderMetadata) {
        UNIT_ASSERT_VALUES_EQUAL(MakeJournalPath("/Root/src"), "/Root/src/.metadata/journal");
    }

}

}
