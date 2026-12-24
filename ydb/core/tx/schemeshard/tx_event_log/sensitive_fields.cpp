#include "sensitive_fields.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/library/protobuf_printer/security_printer.h>

#include <util/generic/set.h>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>

#include <optional>
#include <vector>

namespace NKikimr::NSchemeShard {

namespace {

using TFieldNames = TSet<TString>;

const TString StreamingQueryUserToken = "__operation_owner_user_token";
const TString AuthTokenField = "NKikimrSchemeOp.TAuth.Token";
const TString IamInitialTokenField = "NKikimrReplication.TIamCredentials.InitialToken";

bool IsEmptyString(const google::protobuf::Message& message, const google::protobuf::FieldDescriptor* field) {
    return !field->is_repeated()
        && field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_STRING
        && message.GetReflection()->GetString(message, field).empty();
}

void CollectSensitiveFields(
    const google::protobuf::Message& message,
    const TString& prefix,
    TFieldNames& names)
{
    const auto* reflection = message.GetReflection();
    std::vector<const google::protobuf::FieldDescriptor*> fields;
    reflection->ListFields(message, &fields);

    for (const auto* field : fields) {
        const TString name = prefix + field->name();
        const bool hasSecretName = field->full_name() == AuthTokenField || field->full_name() == IamInitialTokenField;
        if (!hasSecretName && TSecurityTextFormatPrinterBase::IsSensitive(message.GetDescriptor(), field)) {
            if (!IsEmptyString(message, field)) {
                names.insert(name);
            }
        } else if (field->message_type()) {
            if (field->is_repeated()) {
                for (int index = 0; index < reflection->FieldSize(message, field); ++index) {
                    CollectSensitiveFields(reflection->GetRepeatedMessage(message, field, index), name + ".", names);
                }
            } else {
                CollectSensitiveFields(reflection->GetMessage(message, field), name + ".", names);
            }
        }
    }
}

TFieldNames ClearMarkedFields(google::protobuf::Message& message) {
    TFieldNames names;
    CollectSensitiveFields(message, TString(), names);
    constexpr bool discardUnknownFields = true;
    NKikimr::ClearSensitiveFields(message, discardUnknownFields);
    return names;
}

std::optional<TString> FindTokenSecretName(const NKikimrSchemeOp::TExternalDataSourceDescription& source) {
    if (!source.GetAuth().HasToken()) {
        return std::nullopt;
    }
    return source.GetAuth().GetToken().GetTokenSecretName();
}

void SetTokenSecretName(NKikimrSchemeOp::TExternalDataSourceDescription& source, const TString& secretName) {
    source.MutableAuth()->MutableToken()->SetTokenSecretName(secretName);
}

const NKikimrReplication::TIamCredentials& GetIamCredentials(const NKikimrSchemeOp::TReplicationDescription& replication) {
    return replication.GetConfig().GetSrcConnectionParams().GetIamCredentials();
}

std::optional<TString> FindIamTokenSecretName(const NKikimrSchemeOp::TReplicationDescription& replication) {
    const auto& credentials = GetIamCredentials(replication);
    if (!credentials.GetInitialToken().HasTokenSecretName()) {
        return std::nullopt;
    }
    return credentials.GetInitialToken().GetTokenSecretName();
}

void SetIamTokenSecretName(NKikimrSchemeOp::TReplicationDescription& replication, const TString& secretName) {
    replication.MutableConfig()->MutableSrcConnectionParams()->MutableIamCredentials()
        ->MutableInitialToken()->SetTokenSecretName(secretName);
}

void ClearStreamingQueryUserToken(
    NKikimrSchemeOp::TStreamingQueryDescription& query,
    const TString& queryFieldName,
    TFieldNames& names)
{
    if (query.HasProperties()
        && query.MutableProperties()->MutableProperties()->erase(StreamingQueryUserToken) > 0)
    {
        names.insert(queryFieldName + ".Properties.Properties." + StreamingQueryUserToken);
    }
}

}

TVector<TString> ClearTxEventSecrets(NKikimrSchemeOp::TModifyScheme& modifyScheme) {
    const auto tokenSecretName = FindTokenSecretName(modifyScheme.GetCreateExternalDataSource());
    const auto createdIamTokenSecretName = FindIamTokenSecretName(modifyScheme.GetReplication());
    const auto alteredIamTokenSecretName = FindIamTokenSecretName(modifyScheme.GetAlterReplication());
    auto names = ClearMarkedFields(modifyScheme);
    if (createdIamTokenSecretName) {
        SetIamTokenSecretName(*modifyScheme.MutableReplication(), *createdIamTokenSecretName);
    }
    if (alteredIamTokenSecretName) {
        SetIamTokenSecretName(*modifyScheme.MutableAlterReplication(), *alteredIamTokenSecretName);
    }
    if (tokenSecretName) {
        SetTokenSecretName(*modifyScheme.MutableCreateExternalDataSource(), *tokenSecretName);
    }
    if (modifyScheme.HasCreateStreamingQuery()) {
        ClearStreamingQueryUserToken(*modifyScheme.MutableCreateStreamingQuery(), "CreateStreamingQuery", names);
    }
    return {names.begin(), names.end()};
}

TVector<TString> ClearTxEventSecrets(NKikimrSchemeOp::TPathDescription& description) {
    const auto tokenSecretName = FindTokenSecretName(description.GetExternalDataSourceDescription());
    const auto iamTokenSecretName = FindIamTokenSecretName(description.GetReplicationDescription());
    auto names = ClearMarkedFields(description);
    if (iamTokenSecretName) {
        SetIamTokenSecretName(*description.MutableReplicationDescription(), *iamTokenSecretName);
    }
    if (tokenSecretName) {
        SetTokenSecretName(*description.MutableExternalDataSourceDescription(), *tokenSecretName);
    }
    if (description.HasStreamingQueryDescription()) {
        ClearStreamingQueryUserToken(
            *description.MutableStreamingQueryDescription(), "StreamingQueryDescription", names);
    }
    return {names.begin(), names.end()};
}

}
