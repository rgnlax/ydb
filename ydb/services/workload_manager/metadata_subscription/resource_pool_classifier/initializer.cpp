#include "initializer.h"
#include "object.h"
#include "scheme_events.h"

namespace NKikimr::NWorkloadManager {

namespace {

void AddColumn(Ydb::Table::CreateTableRequest& request, const TString& name, Ydb::Type::PrimitiveTypeId type, bool primary = false) {
    if (primary) {
        request.add_primary_key(name);
    }

    auto& column = *request.add_columns();
    column.set_name(name);
    column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(type);
}

}   // anonymous namespace

void TResourcePoolClassifierInitializer::DoPrepare(NMetadata::NInitializer::IInitializerInput::TPtr controller) const {
    TVector<NMetadata::NInitializer::ITableModifier::TPtr> result;
    {
        Ydb::Table::CreateTableRequest request;
        request.set_session_id("");
        request.set_path(TResourcePoolClassifierConfig::GetBehaviour()->GetStorageTablePath());
        AddColumn(request, TResourcePoolClassifierConfig::TDecoder::Database, Ydb::Type::UTF8, true);
        AddColumn(request, TResourcePoolClassifierConfig::TDecoder::Name, Ydb::Type::UTF8, true);
        AddColumn(request, TResourcePoolClassifierConfig::TDecoder::Rank, Ydb::Type::INT64);
        AddColumn(request, TResourcePoolClassifierConfig::TDecoder::ConfigJson, Ydb::Type::JSON_DOCUMENT);
        result.emplace_back(
            std::make_shared<NMetadata::NInitializer::TGenericTableModifier<NMetadata::NRequest::TDialogCreateTable>>(request, "create"));

        auto historyRequest = TResourcePoolClassifierConfig::AddHistoryTableScheme(request);
        result.emplace_back(std::make_shared<NMetadata::NInitializer::TGenericTableModifier<NMetadata::NRequest::TDialogCreateTable>>(
            historyRequest, "create_history"));
    }
    result.emplace_back(NMetadata::NInitializer::TACLModifierConstructor::GetReadOnlyModifier(
        TResourcePoolClassifierConfig::GetBehaviour()->GetStorageTablePath(), "acl"));
    result.emplace_back(NMetadata::NInitializer::TACLModifierConstructor::GetReadOnlyModifier(
        TResourcePoolClassifierConfig::GetBehaviour()->GetStorageHistoryTablePath(), "acl_history"));
    if (AppData()->FeatureFlags.GetEnableSchemeObjectEvents()) {
        auto registerPrivateTable = [&](const Ydb::Table::CreateTableRequest& request, const TString& id) {
            result.emplace_back(std::make_shared<NMetadata::NInitializer::TGenericTableModifier<NMetadata::NRequest::TDialogCreateTable>>(
                request, id));
            result.emplace_back(NMetadata::NInitializer::TACLModifierConstructor::GetNoAccessModifier(request.path(), id + "_acl"));
        };
        Ydb::Table::CreateTableRequest outbox;
        outbox.set_path(GetClassifierOutboxPath());
        AddColumn(outbox, "database", Ydb::Type::UTF8, true);
        AddColumn(outbox, "seq_no", Ydb::Type::UINT64, true);
        AddColumn(outbox, "producer", Ydb::Type::UINT64);
        AddColumn(outbox, "last_seq_no", Ydb::Type::UINT64);
        AddColumn(outbox, "body", Ydb::Type::STRING);
        registerPrivateTable(outbox, "scheme_events");

        auto rejected = outbox;
        rejected.set_path(GetClassifierRejectedPath());
        AddColumn(rejected, "reason", Ydb::Type::UTF8);
        registerPrivateTable(rejected, "scheme_rejected");

        Ydb::Table::CreateTableRequest quarantine;
        quarantine.set_path(GetClassifierQuarantinePath());
        AddColumn(quarantine, "database", Ydb::Type::UTF8, true);
        AddColumn(quarantine, "owner_id", Ydb::Type::UINT64, true);
        AddColumn(quarantine, "local_id", Ydb::Type::UINT64, true);
        AddColumn(quarantine, "name", Ydb::Type::UTF8, true);
        AddColumn(quarantine, "producer", Ydb::Type::UINT64);
        AddColumn(quarantine, "seq_no", Ydb::Type::UINT64);
        AddColumn(quarantine, "may_detach", Ydb::Type::BOOL);
        registerPrivateTable(quarantine, "scheme_quarantine");

        Ydb::Table::CreateTableRequest owners;
        owners.set_path(GetClassifierOwnersPath());
        AddColumn(owners, "database", Ydb::Type::UTF8, true);
        AddColumn(owners, "name", Ydb::Type::UTF8, true);
        AddColumn(owners, "owner_id", Ydb::Type::UINT64);
        AddColumn(owners, "local_id", Ydb::Type::UINT64);
        AddColumn(owners, "producer", Ydb::Type::UINT64);
        AddColumn(owners, "seq_no", Ydb::Type::UINT64);
        registerPrivateTable(owners, "scheme_owners");

        auto progress = owners;
        progress.set_path(GetClassifierProgressPath());
        progress.add_primary_key("owner_id");
        progress.add_primary_key("local_id");
        progress.add_primary_key("producer");
        registerPrivateTable(progress, "scheme_progress");

        Ydb::Table::CreateTableRequest drains;
        drains.set_path(GetClassifierPoolDrainsPath());
        AddColumn(drains, "database", Ydb::Type::UTF8, true);
        AddColumn(drains, "pool", Ydb::Type::UTF8, true);
        AddColumn(drains, "seq_no", Ydb::Type::UINT64);
        registerPrivateTable(drains, "scheme_pool_drains");

        Ydb::Table::CreateTableRequest drops;
        drops.set_path(GetClassifierPoolDropsPath());
        AddColumn(drops, "database", Ydb::Type::UTF8, true);
        AddColumn(drops, "pool", Ydb::Type::UTF8, true);
        AddColumn(drops, "token", Ydb::Type::UINT64);
        AddColumn(drops, "deadline", Ydb::Type::TIMESTAMP);
        registerPrivateTable(drops, "scheme_pool_drops");
    }
    controller->OnPreparationFinished(result);
}

}   // namespace NKikimr::NWorkloadManager
