#include "sensitive_fields.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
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
        if (TSecurityTextFormatPrinterBase::IsSensitive(message.GetDescriptor(), field)) {
            if (field->full_name() != AuthTokenField && !IsEmptyString(message, field)) {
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
    auto names = ClearMarkedFields(modifyScheme);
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
    auto names = ClearMarkedFields(description);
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
