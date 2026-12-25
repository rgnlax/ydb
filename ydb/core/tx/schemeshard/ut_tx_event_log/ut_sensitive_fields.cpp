#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/schemeshard/tx_event_log/sensitive_fields.h>

#include <library/cpp/testing/unittest/registar.h>

#include <google/protobuf/message.h>
#include <google/protobuf/unknown_field_set.h>

using namespace NKikimr;
using namespace NKikimr::NSchemeShard;

Y_UNIT_TEST_SUITE(TTxEventSecretsTest) {
    Y_UNIT_TEST(ShouldClearMarkedFieldAndReportItsName) {
        // given
        NKikimrSchemeOp::TModifyScheme modifyScheme;
        modifyScheme.MutableCreateSecret()->SetName("secret");
        modifyScheme.MutableCreateSecret()->SetValue("value");

        // when
        const auto clearedFields = ClearTxEventSecrets(modifyScheme);

        // then
        UNIT_ASSERT_VALUES_EQUAL(clearedFields.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(clearedFields[0], "CreateSecret.Value");
        UNIT_ASSERT(!modifyScheme.GetCreateSecret().HasValue());
        UNIT_ASSERT_VALUES_EQUAL(modifyScheme.GetCreateSecret().GetName(), "secret");
    }

    Y_UNIT_TEST(ShouldNotReportEmptyMarkedField) {
        // given
        NKikimrSchemeOp::TModifyScheme modifyScheme;
        modifyScheme.MutableAssignBlockStoreVolume()->SetName("volume");
        modifyScheme.MutableAssignBlockStoreVolume()->SetNewMountToken("");

        // when
        const auto clearedFields = ClearTxEventSecrets(modifyScheme);

        // then
        UNIT_ASSERT(clearedFields.empty());
        UNIT_ASSERT(!modifyScheme.GetAssignBlockStoreVolume().HasNewMountToken());
    }

    Y_UNIT_TEST(ShouldKeepTokenSecretNameOfExternalDataSource) {
        // given
        NKikimrSchemeOp::TModifyScheme modifyScheme;
        auto& auth = *modifyScheme.MutableCreateExternalDataSource()->MutableAuth();
        auth.MutableToken()->SetTokenSecretName("token-secret");

        // when
        const auto clearedFields = ClearTxEventSecrets(modifyScheme);

        // then
        UNIT_ASSERT(clearedFields.empty());
        UNIT_ASSERT_VALUES_EQUAL(
            modifyScheme.GetCreateExternalDataSource().GetAuth().GetToken().GetTokenSecretName(), "token-secret");
    }

    Y_UNIT_TEST(ShouldKeepSecretNameAndClearValueOfIamInitialToken) {
        // given
        NKikimrSchemeOp::TModifyScheme modifyScheme;
        auto& credentials = *modifyScheme.MutableReplication()->MutableConfig()
            ->MutableSrcConnectionParams()->MutableIamCredentials();
        credentials.MutableInitialToken()->SetToken("token");
        credentials.MutableInitialToken()->SetTokenSecretName("token-secret");

        // when
        const auto clearedFields = ClearTxEventSecrets(modifyScheme);

        // then
        UNIT_ASSERT_VALUES_EQUAL(clearedFields.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(
            clearedFields[0], "Replication.Config.SrcConnectionParams.IamCredentials.InitialToken.Token");
        UNIT_ASSERT(!credentials.GetInitialToken().HasToken());
        UNIT_ASSERT_VALUES_EQUAL(credentials.GetInitialToken().GetTokenSecretName(), "token-secret");
    }

    Y_UNIT_TEST(ShouldKeepSecretNameAndClearValueOfIamInitialTokenInDescription) {
        // given
        NKikimrSchemeOp::TPathDescription description;
        auto& credentials = *description.MutableReplicationDescription()->MutableConfig()
            ->MutableSrcConnectionParams()->MutableIamCredentials();
        credentials.MutableInitialToken()->SetToken("token");
        credentials.MutableInitialToken()->SetTokenSecretName("token-secret");

        // when
        const auto clearedFields = ClearTxEventSecrets(description);

        // then
        UNIT_ASSERT_VALUES_EQUAL(clearedFields.size(), 1u);
        UNIT_ASSERT(!credentials.GetInitialToken().HasToken());
        UNIT_ASSERT_VALUES_EQUAL(credentials.GetInitialToken().GetTokenSecretName(), "token-secret");
    }

    Y_UNIT_TEST(ShouldClearSecretsOfDescription) {
        // given
        NKikimrSchemeOp::TPathDescription description;
        description.MutableBlockStoreVolumeDescription()->SetName("volume");
        description.MutableBlockStoreVolumeDescription()->SetMountToken("mount-token");
        auto& properties = *description.MutableStreamingQueryDescription()->MutableProperties()->MutableProperties();
        properties["__operation_owner_user_token"] = "user-token";
        properties["run"] = "true";

        // when
        const auto clearedFields = ClearTxEventSecrets(description);

        // then
        UNIT_ASSERT_VALUES_EQUAL(clearedFields.size(), 2u);
        UNIT_ASSERT(!description.GetBlockStoreVolumeDescription().HasMountToken());
        UNIT_ASSERT_VALUES_EQUAL(description.GetBlockStoreVolumeDescription().GetName(), "volume");
        UNIT_ASSERT_VALUES_EQUAL(properties.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(properties.at("run"), "true");
    }

    Y_UNIT_TEST(ShouldClearUserTokenOfStreamingQuery) {
        // given
        NKikimrSchemeOp::TModifyScheme modifyScheme;
        auto& properties = *modifyScheme.MutableCreateStreamingQuery()->MutableProperties()->MutableProperties();
        properties["__operation_owner_user_token"] = "token";
        properties["run"] = "true";

        // when
        const auto clearedFields = ClearTxEventSecrets(modifyScheme);

        // then
        UNIT_ASSERT_VALUES_EQUAL(clearedFields.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(properties.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(properties.at("run"), "true");
    }

    Y_UNIT_TEST(ShouldDiscardUnknownFields) {
        // given
        NKikimrSchemeOp::TModifyScheme modifyScheme;
        modifyScheme.GetReflection()->MutableUnknownFields(&modifyScheme)->AddLengthDelimited(100500, "unknown");

        // when
        ClearTxEventSecrets(modifyScheme);

        // then
        UNIT_ASSERT(modifyScheme.GetReflection()->GetUnknownFields(modifyScheme).empty());
    }
}
