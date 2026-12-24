#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/scheme/protos/pathid.pb.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_object.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDdlGateway {

namespace {

NKikimrScheme::TEvDescribeSchemeResult MakeResult(
    const TString& path,
    NKikimrSchemeOp::EPathType pathType,
    NKikimrSchemeOp::EPathSubType pathSubType = NKikimrSchemeOp::EPathSubTypeEmpty)
{
    NKikimrScheme::TEvDescribeSchemeResult result;
    result.SetPath(path);
    auto& self = *result.MutablePathDescription()->MutableSelf();
    self.SetSchemeshardId(41);
    self.SetPathId(42);
    self.SetPathType(pathType);
    self.SetPathSubType(pathSubType);
    return result;
}

}

Y_UNIT_TEST_SUITE(TDdlObjectTest) {
    Y_UNIT_TEST(ShouldFindParentTypeWhenObjectIsPartOfTable) {
        // given
        const auto indexTable = MakeResult(
            "/Root/orders/by_name/indexImplTable",
            NKikimrSchemeOp::EPathTypeTable,
            NKikimrSchemeOp::EPathSubTypeSyncIndexImplTable);
        const auto streamTopic = MakeResult(
            "/Root/orders/changes/streamImpl",
            NKikimrSchemeOp::EPathTypePersQueueGroup,
            NKikimrSchemeOp::EPathSubTypeStreamImpl);
        const auto topic = MakeResult("/Root/inbox", NKikimrSchemeOp::EPathTypePersQueueGroup);

        // when
        const auto indexTableObject = ParseDdlObject(indexTable).Object;
        const auto streamTopicObject = ParseDdlObject(streamTopic).Object;
        const auto topicObject = ParseDdlObject(topic).Object;

        // then
        UNIT_ASSERT(indexTableObject.GetParentPathType() == NKikimrSchemeOp::EPathTypeTableIndex);
        UNIT_ASSERT(streamTopicObject.GetParentPathType() == NKikimrSchemeOp::EPathTypeCdcStream);
        UNIT_ASSERT(!topicObject.HasParentPathType());
    }

    Y_UNIT_TEST(ShouldListIndexesAndStreamsWhenTableIsDescribed) {
        // given
        auto result = MakeResult("/Root/orders", NKikimrSchemeOp::EPathTypeTable);
        auto& table = *result.MutablePathDescription()->MutableTable();
        auto& index = *table.AddTableIndexes();
        index.SetName("by_name");
        index.SetPathOwnerId(41);
        index.SetLocalPathId(43);
        index.SetType(NKikimrSchemeOp::EIndexTypeGlobalUnique);
        auto& stream = *table.AddCdcStreams();
        stream.SetName("20261224_continuousBackupImpl");
        stream.MutablePathId()->SetLocalId(50);

        // when
        const auto described = ParseDdlObject(result);

        // then
        UNIT_ASSERT_VALUES_EQUAL(described.Children.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(described.Children[0].GetPath(), "/Root/orders/by_name");
        UNIT_ASSERT(described.Children[0].GetIndexType() == NKikimrSchemeOp::EIndexTypeGlobalUnique);
        UNIT_ASSERT_VALUES_EQUAL(described.Children[1].GetPathId().GetLocalId(), 50u);
        UNIT_ASSERT(described.Children[1].GetIsServiceStream());
    }

    Y_UNIT_TEST(ShouldNameDataSourceWhenExternalTableIsDescribed) {
        // given
        auto result = MakeResult("/Root/logs", NKikimrSchemeOp::EPathTypeExternalTable);
        result.MutablePathDescription()->MutableExternalTableDescription()->SetDataSourcePath("/Root/storage");

        // when
        const auto described = ParseDdlObject(result);

        // then
        UNIT_ASSERT_VALUES_EQUAL(described.Object.GetSourcePath(), "/Root/storage");
    }

    Y_UNIT_TEST(ShouldMarkObjectAsServiceWhenItIsReplica) {
        // given
        auto topic = MakeResult("/Root/inbox", NKikimrSchemeOp::EPathTypePersQueueGroup);
        topic.MutablePathDescription()->MutablePersQueueGroup()->MutablePQTabletConfig()
            ->MutablePartitionConfig()->MutableMirrorFrom();
        auto secret = MakeResult("/Root/token", NKikimrSchemeOp::EPathTypeSecret);
        secret.MutablePathDescription()->MutableSecretDescription()->SetMode(
            NKikimrSchemeOp::TSecretDescription::READ_ONLY);
        const auto ordinaryTopic = MakeResult("/Root/outbox", NKikimrSchemeOp::EPathTypePersQueueGroup);

        // when
        const auto topicObject = ParseDdlObject(topic).Object;
        const auto secretObject = ParseDdlObject(secret).Object;
        const auto ordinaryTopicObject = ParseDdlObject(ordinaryTopic).Object;

        // then
        UNIT_ASSERT(topicObject.GetIsServiceObject());
        UNIT_ASSERT(secretObject.GetIsServiceObject());
        UNIT_ASSERT(!ordinaryTopicObject.HasIsServiceObject());
    }
}

}
