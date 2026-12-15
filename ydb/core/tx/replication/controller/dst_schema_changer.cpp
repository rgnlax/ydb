#include "dst_schema_changer.h"

#include "logging.h"
#include "private_events.h"
#include "scheme_object_event_handlers.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/replication/common/family_settings.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_set_column_constraint.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <google/protobuf/util/message_differencer.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/stream/output.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

using namespace NSchemeShard;

namespace {

using TFamily = NKikimrReplication::TSchemaChange::TFamily;

bool IsSupportedCodec(NKikimrSchemeOp::EColumnCodec codec) {
    return codec == NKikimrSchemeOp::ColumnCodecPlain
        || codec == NKikimrSchemeOp::ColumnCodecLZ4
        || codec == NKikimrSchemeOp::ColumnCodecZSTD;
}

bool HasSupportedFamilySettings(const NKikimrSchemeOp::TFamilyDescription& family) {
    if (family.HasColumnCodec()) {
        if (!IsSupportedCodec(family.GetColumnCodec())) {
            return false;
        }
    } else if (family.GetCodec() > 1) {
        return false;
    }

    const auto cacheMode = family.GetColumnCacheMode();
    return cacheMode == NKikimrSchemeOp::ColumnCacheModeRegular
        || cacheMode == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory;
}

} // anonymous namespace

// Executes the data-plane schema change after the controller has parked every
// worker at the same CDC barrier. It always describes before proposing and
// after completion: a completed SchemeShard notification alone is not enough
// to distinguish a replay from a conflicting concurrent DDL.
class TSchemaChangeDstAlterer: public TActorBootstrapped<TSchemaChangeDstAlterer> {
    void AllocateTxId() {
        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        Become(&TThis::StateAllocateTxId);
    }

    STATEFN(StateAllocateTxId) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateAllocateTxId"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        YDB_LOG_TRACE("Allocated tx id",
            {"txId", ev->Get()->TxId});

        PipeCache = ev->Get()->Services.LeaderPipeCache;
        if (Kind != TReplication::ETargetKind::Table || !DstPathId) {
            return Error(NKikimrScheme::StatusInvalidParameter,
                "schema changes are supported only for existing table targets");
        }

        AllocatedTxId = ev->Get()->TxId;
        DescribeDst();
    }

    STATEFN(StatePersistTxId) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved, Handle);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved::TPtr& ev) {
        if (ReplacingIndex()) {
            IndexDropTxId = ev->Get()->TxId;
        } else {
            TxId = ev->Get()->TxId;
        }
        ProposeAlter();
    }

    void DescribeDst() {
        Sequence = SequencePathIds.begin();
        DescribeNext();
    }

    void DescribeNext() {
        auto id = DstPathId;
        if (Sequence != SequencePathIds.end()) {
            if (!Sequence->second) {
                return Error(NKikimrScheme::StatusPreconditionFailed, "No verified replica for the default sequence generation");
            }
            id = TPathId(SchemeShardId, Sequence->second);
        }
        Send(PipeCache, new TEvPipeCache::TEvForward(new TEvSchemeShard::TEvDescribeScheme(id), SchemeShardId));
        Become(&TThis::StateDescribeDst);
    }

    STATEFN(StateDescribeDst) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateDescribeDst"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            sFunc(TEvents::TEvWakeup, DescribeDst);
        default:
            return StateBase(ev);
        }
    }

    bool CheckColumnFamily(
            const NKikimrSchemeOp::TColumnDescription& column,
            const NKikimrReplication::TSchemaChange::TColumn& desired,
            const THashMap<ui32, TStringBuf>& familyNames,
            TString& error)
    {
        // Family IDs are local to the destination cluster.
        const auto family = familyNames.find(column.GetFamily());
        if (family == familyNames.end() || family->second.empty()) {
            error = TStringBuilder() << "destination column '" << column.GetName()
                << "' refers to unknown family id " << column.GetFamily();
            return false;
        }

        if (family->second == desired.GetFamily()) {
            return true;
        }

        auto* changed = Alter.MutableAlterTable()->AddColumns();
        changed->SetName(column.GetName());
        changed->SetFamilyName(desired.GetFamily());
        if (error.empty()) {
            error = TStringBuilder() << "column '" << column.GetName() << "' family"
                << ": expected " << desired.GetFamily()
                << ", actual " << family->second;
        }

        return true;
    }

    bool CheckAndBuildFamily(
            const NKikimrReplication::TSchemaChange::TFamily& desired,
            const NKikimrSchemeOp::TFamilyDescription* actual,
            TString& error)
    {
        if (actual && !HasSupportedFamilySettings(*actual)) {
            error = TStringBuilder() << "destination column family '" << desired.GetName()
                << "' has unsupported compression or cache mode";
            return false;
        }

        const TFamilySettings expectedSettings{
            .Media = desired.GetMedia(),
            .Compression = desired.GetCompression(),
            .CacheMode = desired.GetCacheMode(),
            .CompressionLevel = desired.GetCompression() == TFamily::COMPRESSION_ZSTD
                ? std::make_optional(desired.GetCompressionLevel())
                : std::nullopt,
        };
        const auto actualSettings = TFamilySettings::FromProto(actual);
        if (actual && expectedSettings == actualSettings) {
            return true;
        }

        auto* changed = Alter.MutableAlterTable()->MutablePartitionConfig()->AddColumnFamilies();
        changed->SetName(desired.GetName());
        if (actualSettings.Media != expectedSettings.Media) {
            auto* data = changed->MutableStorageConfig()->MutableData();
            if (expectedSettings.Media) {
                data->SetPreferredPoolKind(desired.GetMedia());
                data->SetAllowOtherKinds(false);
            }
        }

        if (!actual || actualSettings.Compression != expectedSettings.Compression) {
            switch (desired.GetCompression()) {
                case TFamily::COMPRESSION_OFF:
                    changed->SetColumnCodec(NKikimrSchemeOp::ColumnCodecPlain);
                    break;
                case TFamily::COMPRESSION_LZ4:
                    changed->SetColumnCodec(NKikimrSchemeOp::ColumnCodecLZ4);
                    break;
                case TFamily::COMPRESSION_ZSTD:
                    changed->SetColumnCodec(NKikimrSchemeOp::ColumnCodecZSTD);
                    break;
                default:
                    error = TStringBuilder() << "unsupported compression for column family '"
                        << desired.GetName() << "'";
                    return false;
            }
        }

        if (const auto level = expectedSettings.CompressionLevel; level && level != actualSettings.CompressionLevel) {
            changed->SetColumnCodecLevel(*level);
        }

        if (!actual || actualSettings.CacheMode != expectedSettings.CacheMode) {
            changed->SetColumnCacheMode(desired.GetCacheMode() == TFamily::CACHE_MODE_IN_MEMORY
                ? NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory
                : NKikimrSchemeOp::ColumnCacheModeRegular);
        }

        if (!error.empty()) {
            return true;
        }

        if (!actual && desired.GetName() != DefaultFamilyName) {
            error = TStringBuilder() << "missing column family '" << desired.GetName() << "'";
        } else {
            error = TStringBuilder() << "column family '" << desired.GetName() << "' differs"
                << ": expected " << expectedSettings
                << ", actual " << actualSettings;
        }

        return true;
    }

    bool CheckAndBuildFamilies(const NKikimrSchemeOp::TTableDescription& current, TString& error) {
        THashSet<TString> desiredFamilies;
        for (const auto& family : DesiredSchema.GetFamilies()) {
            if (!family.GetName() || !desiredFamilies.insert(family.GetName()).second) {
                error = "schema change contains an invalid or duplicate column family";
                return false;
            }
        }

        for (const auto& column : DesiredSchema.GetColumns()) {
            if (!desiredFamilies.contains(column.GetFamily())) {
                error = TStringBuilder() << "column '" << column.GetName() << "' names unknown family '"
                    << column.GetFamily() << "'";
                return false;
            }
        }

        THashMap<TString, const NKikimrSchemeOp::TFamilyDescription*> currentFamilies;
        for (const auto& family : current.GetPartitionConfig().GetColumnFamilies()) {
            const TString name(GetFamilyName(family));
            if (name.empty() || !currentFamilies.emplace(name, &family).second) {
                error = "destination table has an invalid or duplicate column family";
                return false;
            }
        }

        for (const auto& desired : DesiredSchema.GetFamilies()) {
            const auto it = currentFamilies.find(desired.GetName());
            const auto* actual = it == currentFamilies.end() ? nullptr : it->second;
            if (!CheckAndBuildFamily(desired, actual, error)) {
                return false;
            }
        }

        return true;
    }

    bool CheckPrimaryKeyExtension(const NKikimrSchemeOp::TTableDescription& current, TString& error) {
        const auto previous = DesiredSchema.GetPreviousPrimaryKeySize();
        if (GlobalConsistency || !RequireIndexEvent || !previous || previous >= DesiredSchema.PrimaryKeyColumnNamesSize()
            || (current.KeyColumnNamesSize() != previous && current.KeyColumnNamesSize() != DesiredSchema.PrimaryKeyColumnNamesSize())
            || current.TableIndexesSize() || DesiredSchema.GetIndexes().ItemsSize())
        {
            error = "Primary key extension requires the original or final key on an unindexed ROW replica with SchemeObjectEvents";
            return false;
        }
        const auto& config = current.GetReplicationConfig();
        if (!ReplicationPathId || !config.HasOwnerPathId() || TPathId::FromProto(config.GetOwnerPathId()) != ReplicationPathId
            || config.GetMode() != NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY)
        {
            error = "Replica owner changed before the primary key extension";
            return false;
        }
        if (!IndexEvent) {
            WaitingForIndexEvent = true;
            return true;
        }
        const auto& change = IndexEvent->GetPrimaryKeyExtended();
        const auto& keys = DesiredSchema.GetPrimaryKeyColumnNames();
        if (!change.GetBarrierTxId() || change.GetBarrierTxId() != DesiredSchema.GetVersion().GetTxId()
            || IndexEvent->GetVersion() != DesiredSchema.GetVersion().GetStep()
            || change.GetPreviousPrimaryKeySize() != previous
            || !std::equal(keys.begin(), keys.end(), change.GetKeyColumnNames().begin(), change.GetKeyColumnNames().end()))
        {
            error = "Primary key extension does not match the table CDC barrier";
            return false;
        }
        return true;
    }

    bool CheckAndBuildAlter(const NKikimrSchemeOp::TTableDescription& current, TString& error) {
        const bool keyExtension = DesiredSchema.HasPreviousPrimaryKeySize();
        if (keyExtension) {
            if (!CheckPrimaryKeyExtension(current, error)) {
                return false;
            }
            if (WaitingForIndexEvent) {
                return true;
            }
        } else if (current.KeyColumnNamesSize() != DesiredSchema.PrimaryKeyColumnNamesSize()) {
            error = "primary-key column count differs from the source schema";
            return false;
        }

        THashSet<TString> desiredKeys;
        for (ui32 i = 0; i < DesiredSchema.PrimaryKeyColumnNamesSize(); ++i) {
            const auto& key = DesiredSchema.GetPrimaryKeyColumnNames(i);
            if ((i < current.KeyColumnNamesSize() && current.GetKeyColumnNames(i) != key) || !desiredKeys.insert(key).second) {
                error = "primary-key columns differ from the source schema";
                return false;
            }
        }

        THashMap<TString, const NKikimrReplication::TSchemaChange::TColumn*> desiredColumns;
        for (const auto& column : DesiredSchema.GetColumns()) {
            if (!column.GetName() || !column.GetType() || !desiredColumns.emplace(column.GetName(), &column).second) {
                error = "schema change contains an invalid or duplicate column";
                return false;
            }
        }
        for (const auto& key : desiredKeys) {
            if (!desiredColumns.contains(key)) {
                error = "schema change key does not name a column";
                return false;
            }
        }

        THashSet<TString> currentColumns;
        Alter.Clear();
        Alter.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        Alter.SetInternal(true);
        DstPathId.ToProto(Alter.MutableAlterTable()->MutablePathId());
        if (keyExtension) {
            ReplicationPathId.ToProto(Alter.MutableExpectedReplicationOwnerPathId());
        }

        const bool hasFamilies = DesiredSchema.FamiliesSize() && !DesiredSchema.HasTruncatedTableId();
        THashMap<ui32, TStringBuf> familyNames;
        if (hasFamilies) {
            familyNames.emplace(0, DefaultFamilyName);
            for (const auto& family : current.GetPartitionConfig().GetColumnFamilies()) {
                familyNames.emplace(family.GetId(), GetFamilyName(family));
            }
        }

        for (const auto& column : current.GetColumns()) {
            if (!currentColumns.insert(column.GetName()).second) {
                error = "destination table has duplicate column names";
                return false;
            }
            const auto desired = desiredColumns.find(column.GetName());
            if (desired == desiredColumns.end()) {
                if (desiredKeys.contains(column.GetName())) {
                    error = TStringBuilder() << "attempt to drop primary-key column: " << column.GetName();
                    return false;
                }
                Alter.MutableAlterTable()->AddDropColumns()->SetName(column.GetName());
                if (error.empty()) {
                    error = TStringBuilder() << "unexpected destination column '" << column.GetName() << "'";
                }
                continue;
            }
            if (desired->second->GetType() != column.GetType()) {
                error = TStringBuilder() << "column type differs from source schema: " << column.GetName()
                    << ", source: " << desired->second->GetType()
                    << ", destination: " << column.GetType();
                return false;
            }
            if (hasFamilies && !CheckColumnFamily(column, *desired->second, familyNames, error)) {
                return false;
            }
        }

        if (keyExtension) {
            const auto previous = DesiredSchema.GetPreviousPrimaryKeySize();
            const bool applying = current.KeyColumnNamesSize() == previous;
            for (ui32 index = previous; index < DesiredSchema.PrimaryKeyColumnNamesSize(); ++index) {
                const auto& name = DesiredSchema.GetPrimaryKeyColumnNames(index);
                const auto* column = FindIfPtr(current.GetColumns(), [&](const auto& candidate) {
                    return candidate.GetName() == name;
                });
                if ((applying && column) || (!applying && !column)
                    || (column && (column->GetNotNull() || column->GetIsBuildInProgress() || column->HasDefaultFromLiteral()
                        || column->HasDefaultFromSequence() || column->HasDefaultFromExpression()))
                    || (hasFamilies && desiredColumns.at(name)->GetFamily() != DefaultFamilyName))
                {
                    error = TStringBuilder() << "Expected a new nullable primary key column in the default family: " << name;
                    return false;
                }
            }
            if (applying) {
                *Alter.MutableAlterTable()->MutableKeyColumnNames() = DesiredSchema.GetPrimaryKeyColumnNames();
            }
        }

        for (const auto& desired : DesiredSchema.GetColumns()) {
            if (currentColumns.contains(desired.GetName())) {
                continue;
            }

            auto* added = Alter.MutableAlterTable()->AddColumns();
            added->SetName(desired.GetName());
            added->SetType(desired.GetType());
            if (hasFamilies) {
                added->SetFamilyName(desired.GetFamily());
            }

            if (error.empty()) {
                error = TStringBuilder() << "missing destination column '" << desired.GetName() << "'";
            }
        }

        if (hasFamilies && !CheckAndBuildFamilies(current, error)) {
            return false;
        }

        return true;
    }

    bool IsColumnBuild() const {
        return IndexEvent && IndexEvent->GetColumnConstraintsChanged().GetBackfill();
    }

    bool IsConstraintValidation() const {
        return IndexEvent && IndexEvent->GetColumnConstraintsChanged().GetValidateNotNull();
    }

    bool CheckColumnConstraints(const NKikimrSchemeOp::TTableDescription& current, const TString& path, TString& error) {
        if (!IndexEvent) {
            if (!RequireIndexEvent) {
                error = "Column constraints require SchemeObjectEvents on the replica";
                return false;
            }
            WaitingForIndexEvent = true;
            return true;
        }

        const auto& change = IndexEvent->GetColumnConstraintsChanged();
        const auto& config = current.GetReplicationConfig();
        if (!change.ColumnsSize() || !change.GetBarrierTxId()
            || IndexEvent->GetVersion() != DesiredSchema.GetVersion().GetStep()
            || change.GetBarrierTxId() != DesiredSchema.GetVersion().GetTxId()
            || (change.GetValidateNotNull() && change.GetBackfill()))
        {
            error = "Column constraints event does not match the CDC barrier";
            return false;
        }
        if (!ReplicationPathId || !config.HasOwnerPathId() || TPathId::FromProto(config.GetOwnerPathId()) != ReplicationPathId
            || config.GetMode() != NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY)
        {
            error = "Replica owner changed before the column operation";
            return false;
        }

        AsyncTablePath.clear();
        ReplicationPathId.ToProto(Alter.MutableExpectedReplicationOwnerPathId());
        auto& table = *Alter.MutableAlterTable();
        THashSet<TString> names;
        for (const auto& column : change.GetColumns()) {
            const auto matches = [&](const auto& item) { return item.GetName() == column.GetName(); };
            const auto* desired = FindIfPtr(DesiredSchema.GetColumns(), matches);
            const auto* actual = FindIfPtr(current.GetColumns(), matches);
            if (column.GetDropSequenceColumn()) {
                if (desired || !column.GetName() || !column.GetType() || !names.insert(column.GetName()).second
                    || column.HasNotNull() || column.HasSequencePathId() || IsColumnBuild() || IsConstraintValidation()
                    || (actual && (actual->GetType() != column.GetType() || !actual->HasDefaultFromSequence()
                        || !actual->GetDefaultFromSequence().StartsWith('/'))))
                {
                    error = TStringBuilder() << "Invalid sequence column drop for " << column.GetName();
                    return false;
                }
                continue;
            }
            const bool hasDefault = column.HasDefaultFromLiteral() || column.HasDefaultFromSequence() || column.GetDropDefault();
            if (!desired || column.GetType() != desired->GetType() || !names.insert(column.GetName()).second
                || (!column.HasNotNull() && !hasDefault)
                || (IsColumnBuild() && !column.HasDefaultFromLiteral())
                || (IsConstraintValidation() && (!actual || !column.GetNotNull() || hasDefault))
                || (actual && column.GetNotNull() && !actual->GetNotNull() && !IsConstraintValidation())
                || (!actual && column.GetNotNull() && !IsColumnBuild()))
            {
                error = TStringBuilder() << "Invalid constraint change for column " << column.GetName();
                return false;
            }

            if (column.HasDefaultFromSequence()) {
                const auto* id = SequencePathIds.FindPtr(column.GetDefaultFromSequence());
                if (!id || !*id) {
                    error = "Missing verified default sequence generation";
                    return false;
                }
                auto& guard = *Alter.AddApplyIf();
                guard.SetPathOwnerId(SchemeShardId);
                guard.SetPathId(*id);
            }

            if (column.HasDefaultFromLiteral()) {
                NScheme::TTypeInfo type;
                TString typeMod;
                Ydb::StatusIds::StatusCode status;
                const auto& literal = column.GetDefaultFromLiteral();
                if (!literal.has_value() || !ExtractColumnTypeInfo(type, typeMod, literal.type(), status, error)
                    || NScheme::TypeName(type, typeMod) != column.GetType()
                    || ((column.HasNotNull() ? column.GetNotNull() : actual && actual->GetNotNull())
                        && literal.value().has_null_flag_value()))
                {
                    error = TStringBuilder() << "Invalid default literal for column " << column.GetName();
                    return false;
                }
            }

            const bool updateNotNull = column.HasNotNull() && (!actual || actual->GetNotNull() != column.GetNotNull());
            const bool updateLiteral = column.HasDefaultFromLiteral() && (!actual || !actual->HasDefaultFromLiteral()
                || actual->GetDefaultFromLiteral().SerializeAsString() != column.GetDefaultFromLiteral().SerializeAsString());
            const bool updateSequence = column.HasDefaultFromSequence() && (!actual
                || actual->GetDefaultFromSequence() != column.GetDefaultFromSequence());
            const bool dropDefault = column.GetDropDefault() && actual
                && (actual->HasDefaultFromLiteral() || actual->HasDefaultFromSequence());
            if (!updateNotNull && !updateLiteral && !updateSequence && !dropDefault) {
                if (actual && actual->GetIsBuildInProgress() && (AlterCompletionConfirmed || !TxId)) {
                    error = "Unfinished column build on the replica";
                    return false;
                }
                continue;
            }
            if (IsColumnBuild() && actual) {
                error = TStringBuilder() << "Column already exists with different defaults: " << column.GetName();
                return false;
            }

            auto* altered = FindIfPtr(*table.MutableColumns(), matches);
            if (!altered) {
                altered = table.AddColumns();
                altered->SetName(column.GetName());
            }
            if (updateNotNull) {
                altered->SetNotNull(column.GetNotNull());
            }
            if (updateLiteral) {
                *altered->MutableDefaultFromLiteral() = column.GetDefaultFromLiteral();
            } else if (updateSequence) {
                altered->SetDefaultFromSequence(column.GetDefaultFromSequence());
            } else if (dropDefault) {
                altered->SetEmptyDefault(google::protobuf::NULL_VALUE);
            }
        }

        if ((IsColumnBuild() || IsConstraintValidation()) && HasTableChanges()) {
            if (table.DropColumnsSize() || table.GetPartitionConfig().ColumnFamiliesSize()
                || table.ColumnsSize() != change.ColumnsSize()
                || AnyOf(table.GetColumns(), [&](const auto& column) {
                    return !names.contains(column.GetName()) || (IsColumnBuild() && !column.HasType())
                        || (IsConstraintValidation() && column.HasFamilyName());
                }))
            {
                error = "Cannot combine a column build or NOT NULL validation with unrelated schema changes";
                return false;
            }
            AsyncTablePath = path;
        }

        return true;
    }

    static TString IndexTypeName(NKikimrSchemeOp::EIndexType type) {
        if (type == NKikimrSchemeOp::EIndexTypeGlobal) {
            return "GlobalSync";
        }
        const TString name = NKikimrSchemeOp::EIndexType_Name(type);
        return name.substr(TStringBuf("EIndexType").size());
    }

    template <class TDefinition>
    static bool MatchesIndex(const NKikimrReplication::TSchemaChange::TIndex& expected, const TDefinition& index) {
        return expected.GetType() == IndexTypeName(index.GetType())
            && std::equal(expected.GetIndexColumns().begin(), expected.GetIndexColumns().end(),
                index.GetKeyColumnNames().begin(), index.GetKeyColumnNames().end())
            && std::equal(expected.GetDataColumns().begin(), expected.GetDataColumns().end(),
                index.GetDataColumnNames().begin(), index.GetDataColumnNames().end());
    }

    static bool ValidIndexSettings(const NKikimrSchemeOp::TIndexCreationConfig& index) {
        switch (index.GetType()) {
        case NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree:
            return index.GetVectorIndexKmeansTreeDescription().HasSettings();
        case NKikimrSchemeOp::EIndexTypeGlobalHnsw:
            return index.GetHnswIndexDescription().HasSettings()
                && !index.GetHnswIndexDescription().HasTablePath()
                && !index.GetHnswIndexDescription().HasIndexPath()
                && !index.GetHnswIndexDescription().HasEmbeddingColumnId();
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance:
            return index.GetFulltextIndexDescription().HasSettings();
        case NKikimrSchemeOp::EIndexTypeGlobalJson:
        case NKikimrSchemeOp::EIndexTypeGlobalJsonCompact:
            if (index.HasFulltextIndexDescription()) {
                return !index.GetFulltextIndexDescription().HasSettings() && index.GetFulltextIndexDescription().GetUseRowIdAsDocId();
            }
            [[fallthrough]];
        case NKikimrSchemeOp::EIndexTypeGlobal:
        case NKikimrSchemeOp::EIndexTypeGlobalUnique:
        case NKikimrSchemeOp::EIndexTypeGlobalAsync:
            return !index.HasVectorIndexKmeansTreeDescription() && !index.HasHnswIndexDescription()
                && !index.HasFulltextIndexDescription() && !index.HasBloomFilterDescription()
                && !index.HasBloomNGrammFilterDescription();
        default:
            return false;
        }
    }

    static bool MatchesIndexSettings(const NKikimrSchemeOp::TIndexCreationConfig& definition,
            const NKikimrSchemeOp::TIndexDescription& index)
    {
        using google::protobuf::util::MessageDifferencer;
        return MessageDifferencer::Equivalent(definition.GetHnswIndexDescription().GetSettings(),
                index.GetHnswIndexDescription().GetSettings())
            && MessageDifferencer::Equivalent(definition.GetVectorIndexKmeansTreeDescription(), index.GetVectorIndexKmeansTreeDescription())
            && MessageDifferencer::Equivalent(definition.GetFulltextIndexDescription(), index.GetFulltextIndexDescription());
    }

    bool IsAsyncBuild() const {
        return IndexEvent && IndexEvent->HasIndexCreated()
            && IndexEvent->GetIndexCreated().GetDefinition().GetType() == NKikimrSchemeOp::EIndexTypeGlobalAsync;
    }

    bool CheckAndBuildIndexes(const NKikimrSchemeOp::TTableDescription& current,
            const TString& path, TString& error)
    {
        NotReplicatedIndexes.clear();
        AsyncTablePath.clear();
        DstIndexPathId = 0;
        WaitingForRename = false;
        THashMap<TString, const NKikimrReplication::TSchemaChange::TIndex*> desired;
        for (const auto& index : DesiredSchema.GetIndexes().GetItems()) {
            if (index.GetType() != "LocalBloomFilter" && !desired.emplace(index.GetName(), &index).second) {
                error = "schema change contains duplicate indexes";
                return false;
            }
        }

        const auto& replaced = DesiredSchema.GetReplacedIndex();
        if (replaced && !IndexEvent) {
            if (!RequireIndexEvent) {
                error = "index replacement requires a matching scheme object event";
                return false;
            }
            WaitingForIndexEvent = true;
            return true;
        }

        const auto* definition = IndexEvent && IndexEvent->HasIndexCreated()
            ? &IndexEvent->GetIndexCreated().GetDefinition() : nullptr;
        if (IndexEvent) {
            const auto txId = definition ? IndexEvent->GetIndexCreated().GetBarrierTxId()
                : IndexEvent->GetIndexDropped().GetBarrierTxId();
            if (!txId || DesiredSchema.GetVersion().GetStep() != IndexEvent->GetVersion()
                || DesiredSchema.GetVersion().GetTxId() != txId)
            {
                error = "index event belongs to a different CDC barrier";
                return false;
            }
            const auto& config = current.GetReplicationConfig();
            if (!ReplicationPathId || !config.HasOwnerPathId()
                || TPathId::FromProto(config.GetOwnerPathId()) != ReplicationPathId
                || config.GetMode() != NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY)
            {
                error = "replica owner changed before the index operation";
                return false;
            }
            if (IndexEvent->GetIndexCreated().GetReplacedIndex() != replaced
                || (replaced && (!GlobalConsistency || !definition || !NTableIndex::HasReplicatedImplTables(definition->GetType())
                    || (definition->GetName() == replaced
                        && definition->GetType() != NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree
                        && definition->GetType() != NKikimrSchemeOp::EIndexTypeGlobalHnsw)
                    || (definition->GetName() != replaced && desired.contains(replaced)) || HasTableChanges())))
            {
                error = "index replacement does not match the CDC barrier";
                return false;
            }
            if (definition) {
                const auto it = desired.find(definition->GetName());
                if (it == desired.end() || definition->GetType() == NKikimrSchemeOp::EIndexTypeInvalid
                    || !MatchesIndex(*it->second, *definition) || definition->IndexImplTableDescriptionsSize()
                    || definition->HasState() || !ValidIndexSettings(*definition))
                {
                    error = "index creation event does not match the CDC schema";
                    return false;
                }
            } else if (!IndexEvent->HasIndexDropped() || desired.contains(IndexEvent->GetIndexDropped().GetName())) {
                error = "index drop event does not match the CDC schema";
                return false;
            }
        }

        const NKikimrSchemeOp::TIndexDescription* dropped = nullptr;
        for (const auto& index : current.GetTableIndexes()) {
            if (index.GetType() == NKikimrSchemeOp::EIndexTypeLocalBloomFilter) {
                continue;
            }
            if (replaced && !TxId && index.GetName() == replaced) {
                if (IndexDropComplete || dropped || !index.GetLocalPathId() || index.GetPathOwnerId() != SchemeShardId
                    || index.GetType() != definition->GetType()
                    || (replaced != definition->GetName() && (!MatchesIndex(*desired.at(definition->GetName()), index)
                        || !MatchesIndexSettings(*definition, index))))
                {
                    error = "unexpected destination index to replace";
                    return false;
                }
                dropped = &index;
                continue;
            }
            const auto it = desired.find(index.GetName());
            if (it == desired.end()) {
                if (dropped) {
                    error = "dropping multiple indexes in one schema change is not supported";
                    return false;
                }
                dropped = &index;
                continue;
            }
            if (!MatchesIndex(*it->second, index)) {
                error = TStringBuilder() << "destination index differs from source schema: " << index.GetName();
                return false;
            }
            if (definition && definition->GetName() == index.GetName()) {
                if (!MatchesIndexSettings(*definition, index) || (replaced && (!TxId
                    || index.GetState() == NKikimrSchemeOp::EIndexStateReady)))
                {
                    error = "destination index settings or generation differ from the creation event";
                    return false;
                }
                DstIndexPathId = index.GetLocalPathId();
                if (IsAsyncBuild() && AlterCompletionConfirmed && index.GetState() != NKikimrSchemeOp::EIndexStateReady) {
                    error = "destination asynchronous index did not reach Ready";
                    return false;
                }
            } else if (!IndexEvent && index.GetType() == NKikimrSchemeOp::EIndexTypeGlobal
                && index.GetState() == NKikimrSchemeOp::EIndexStateWriteOnly)
            {
                DstIndexPathId = index.GetLocalPathId();
            }
            desired.erase(it);
        }

        if (replaced && dropped) {
            if (TxId || dropped->GetName() != replaced || desired.size() != 1 || !desired.contains(definition->GetName())) {
                error = "unexpected index to drop during replacement";
                return false;
            }
            return BuildIndexDrop(*dropped, path, error);
        }

        if (RequireIndexEvent && !IndexEvent && dropped && dropped->GetType() == NKikimrSchemeOp::EIndexTypeGlobalAsync
            && desired.size() == 1 && MatchesIndex(*desired.begin()->second, *dropped))
        {
            WaitingForRename = true;
            return true;
        }

        const NKikimrReplication::TSchemaChange::TIndex* added = nullptr;
        for (const auto& [name, index] : desired) {
            if (index->GetType() == "GlobalSync" || (definition && definition->GetName() == name)) {
                if (added || dropped || HasTableChanges()) {
                    error = "combined ADD INDEX and other schema changes are not supported";
                    return false;
                }
                added = index;
                continue;
            }
            if (RequireIndexEvent && !IndexEvent
                && (index->GetType() != "GlobalAsync" || AppData()->FeatureFlags.GetEnableAsyncIndexReplication()))
            {
                WaitingForIndexEvent = true;
                return true;
            }
            const auto& type = index->GetType();
            if (type == "GlobalUnique" || (type == "GlobalAsync" && AppData()->FeatureFlags.GetEnableAsyncIndexReplication())) {
                error = TStringBuilder() << "ADD INDEX replication is not supported: " << name;
                return false;
            }
            NotReplicatedIndexes.push_back(name);
        }

        if ((added || dropped) && RequireIndexEvent && !IndexEvent) {
            WaitingForIndexEvent = true;
            return true;
        }

        if (added) {
            if (IndexEvent && (!definition || definition->GetName() != added->GetName())) {
                error = "unexpected additional index in the CDC schema";
                return false;
            }
            if (IsAsyncBuild()) {
                if (!AppData()->FeatureFlags.GetEnableAsyncIndexReplication()) {
                    error = "asynchronous index replication is disabled";
                    return false;
                }
                AsyncTablePath = path;
                return true;
            }
            if (!GlobalConsistency) {
                error = "ADD SYNC INDEX replication requires global consistency";
                return false;
            }

            Alter.Clear();
            Alter.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateIndexBuild);
            Alter.SetInternal(true);
            auto& build = *Alter.MutableInitiateIndexBuild();
            build.SetTable(path);
            build.SetForReplication(true);
            if (definition) {
                ReplicationPathId.ToProto(Alter.MutableExpectedReplicationOwnerPathId());
                *build.MutableIndex() = *definition;
            } else {
                auto& index = *build.MutableIndex();
                index.SetName(added->GetName());
                index.SetType(NKikimrSchemeOp::EIndexTypeGlobal);
                *index.MutableKeyColumnNames() = added->GetIndexColumns();
                *index.MutableDataColumnNames() = added->GetDataColumns();
            }
            return true;
        }

        if (!dropped) {
            return true;
        }
        if (IndexEvent && (IndexEvent->GetIndexDropped().GetName() != dropped->GetName()
            || IndexEvent->GetIndexDropped().GetType() != dropped->GetType()))
        {
            error = "unexpected index to drop at the destination";
            return false;
        }
        if (HasTableChanges()) {
            error = "combined DROP INDEX and table alteration is not supported";
            return false;
        }

        return BuildIndexDrop(*dropped, path, error);
    }

    bool BuildIndexDrop(const NKikimrSchemeOp::TIndexDescription& dropped, const TString& path, TString& error) {
        const auto parts = SplitPath(path);
        if (parts.empty()) {
            error = "destination table path is missing";
            return false;
        }

        Alter.Clear();
        Alter.SetOperationType(NKikimrSchemeOp::ESchemeOpDropIndex);
        Alter.SetInternal(true);
        Alter.SetWorkingDir(TString(ExtractParent(path)));
        Alter.MutableDropIndex()->SetTableName(parts.back());
        Alter.MutableDropIndex()->SetIndexName(dropped.GetName());
        if (IndexEvent) {
            ReplicationPathId.ToProto(Alter.MutableExpectedReplicationOwnerPathId());
        }
        Alter.AddApplyIf()->SetPathId(dropped.GetLocalPathId());
        return true;
    }

    bool CheckAndBuildTruncate(const NKikimrSchemeOp::TPathDescription& dst, const TString& path, TString& error) {
        const auto& table = dst.GetTable();
        const auto& config = table.GetReplicationConfig();
        if (GlobalConsistency || !RequireIndexEvent) {
            error = "TRUNCATE requires ROW consistency and SchemeObjectEvents";
            return false;
        }
        if (!ReplicationPathId || !config.HasOwnerPathId() || TPathId::FromProto(config.GetOwnerPathId()) != ReplicationPathId
            || config.GetMode() != NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY
            || config.GetConsistencyLevel() != NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_ROW
            || dst.GetSelf().GetSchemeshardId() != DstPathId.OwnerId || dst.GetSelf().GetPathId() != DstPathId.LocalPathId
            || CanonizePath(path) != CanonizePath(DstPath) || !table.GetTableSchemaVersion() || HasTableChanges())
        {
            error = "TRUNCATE destination identity, owner or schema differs from the table barrier";
            return false;
        }
        if (!IndexEvent) {
            WaitingForIndexEvent = true;
            return true;
        }
        const auto& change = IndexEvent->GetTableTruncated();
        if (!IndexEvent->HasTableTruncated() || change.GetSourceSchemaVersion() != DesiredSchema.GetSourceSchemaVersion()
            || IndexEvent->GetVersion() != DesiredSchema.GetVersion().GetStep()
            || change.GetBarrierTxId() != DesiredSchema.GetVersion().GetTxId()
            || TPathId::FromProto(IndexEvent->GetEntity().GetPath().GetPathId()) != TPathId::FromProto(DesiredSchema.GetTruncatedTableId()))
        {
            error = "TRUNCATE event does not match the table barrier";
            return false;
        }
        if (TxId && config.GetLastTruncateTxId() == TxId) {
            return true;
        }
        const auto* handler = FindSchemeObjectEventHandler(IndexEvent->GetChangeCase());
        Alter = std::get<NKikimrSchemeOp::TModifyScheme>(handler->BuildOperation(*IndexEvent, path, dst));
        ReplicationPathId.ToProto(Alter.MutableExpectedReplicationOwnerPathId());
        return true;
    }

    bool HasTableChanges() const {
        const auto& alter = Alter.GetAlterTable();
        return Alter.HasTruncateTable()
            || alter.ColumnsSize()
            || alter.DropColumnsSize()
            || alter.GetPartitionConfig().ColumnFamiliesSize();
    }

    bool HasChanges() const {
        return HasTableChanges()
            || Alter.HasCreateCdcStream()
            || Alter.HasAlterCdcStream()
            || Alter.HasDropCdcStream()
            || !AsyncTablePath.empty()
            || Alter.HasDropIndex()
            || Alter.HasInitiateIndexBuild()
            || Alter.HasApplyIndexBuild()
            || Alter.HasCancelIndexBuild();
    }

    NKikimrScheme::EStatus CheckAndBuildIndexCompletion(
            const NKikimrSchemeOp::TTableDescription& current,
            const TString& path,
            TString& error)
    {
        bool found = false;
        Alter.Clear();
        for (const auto& index : current.GetTableIndexes()) {
            if (index.GetName() != ReadyIndex) {
                continue;
            }

            found = true;
            const auto state = index.GetState();
            const bool validState = state == NKikimrSchemeOp::EIndexStateWriteOnly
                || state == NKikimrSchemeOp::EIndexStateReady || state == NKikimrSchemeOp::EIndexStateNotReady;
            if (!NTableIndex::HasReplicatedImplTables(index.GetType()) || !validState
                || (IndexPathId && index.GetLocalPathId() != IndexPathId)) {
                error = "Unexpected replica index type or state";
                return NKikimrScheme::StatusPreconditionFailed;
            }

            if (index.GetState() != NKikimrSchemeOp::EIndexStateReady) {
                if (IndexPathId) {
                    Alter.AddApplyIf()->SetPathId(IndexPathId);
                }
                if (ReplicationPathId && (current.GetReplicationConfig().HasOwnerPathId()
                    || AppData()->FeatureFlags.GetEnableAsyncReplicationTableOwnership()))
                {
                    ReplicationPathId.ToProto(Alter.MutableExpectedReplicationOwnerPathId());
                }
                Alter.SetOperationType(CancelIndex ? NKikimrSchemeOp::ESchemeOpCancelIndexBuild
                    : NKikimrSchemeOp::ESchemeOpApplyIndexBuild);
                Alter.SetInternal(true);
                auto& apply = *(CancelIndex ? Alter.MutableCancelIndexBuild() : Alter.MutableApplyIndexBuild());
                apply.SetTablePath(path);
                apply.SetIndexName(ReadyIndex);
                apply.SetSnapshotTxId(SnapshotTxId);
                apply.SetBuildIndexId(SnapshotTxId);
                apply.SetForReplication(true);
            }
        }

        if (!found && !CancelIndex) {
            error = "Replica index disappeared before Ready";
            return NKikimrScheme::StatusPathDoesNotExist;
        }

        return NKikimrScheme::StatusSuccess;
    }

    bool CheckAndBuildChangefeed(const NKikimrSchemeOp::TPathDescription& dst, const TString& path, TString& error) {
        if (StopBeforeTableChange) {
            error = "Initial changefeed scan would cross an uncommitted GLOBAL interval shared by multiple targets";
            return false;
        }
        const auto& owner = dst.GetTable().GetReplicationConfig();
        if (!ReplicationPathId || !owner.HasOwnerPathId() || TPathId::FromProto(owner.GetOwnerPathId()) != ReplicationPathId
            || owner.GetMode() != NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY)
        {
            error = "Changefeed requires a read-only table owned by this replication";
            return false;
        }
        const auto& event = *ChangefeedEvent;
        const auto& name = event.HasChangefeedCreated() ? event.GetChangefeedCreated().GetName()
            : event.HasChangefeedAltered() ? event.GetChangefeedAltered().GetName() : event.GetChangefeedDropped().GetName();
        const auto* handler = FindSchemeObjectEventHandler(event.GetChangeCase());
        if (name.empty() || !handler || (!event.HasChangefeedCreated() && !ChangefeedPathId)) {
            error = "Missing changefeed definition or destination identity";
            return false;
        }

        Alter.Clear();
        DstChangefeedPathId = 0;
        for (const auto& stream : dst.GetTable().GetCdcStreams()) {
            if (stream.GetName() != name) {
                continue;
            }
            const auto id = TPathId::FromProto(stream.GetPathId());
            if (id.OwnerId != SchemeShardId || !id.LocalPathId
                || (event.HasChangefeedCreated() ? !TxId : id.LocalPathId != ChangefeedPathId))
            {
                error = "Destination changefeed does not belong to this operation";
                return false;
            }
            DstChangefeedPathId = id.LocalPathId;
            if (event.HasChangefeedCreated()
                || (event.HasChangefeedAltered() && stream.GetState() == NKikimrSchemeOp::ECdcStreamStateDisabled))
            {
                return true;
            }
            break;
        }
        if (!DstChangefeedPathId && !event.HasChangefeedCreated()) {
            if (event.HasChangefeedDropped() && TxId) {
                return true;
            }
            error = "Destination changefeed is missing";
            return false;
        }

        Alter = std::get<NKikimrSchemeOp::TModifyScheme>(handler->BuildOperation(event, path, dst));
        Alter.SetInternal(true);
        Alter.SetFailOnExist(true);
        ReplicationPathId.ToProto(Alter.MutableExpectedReplicationOwnerPathId());
        Alter.AddApplyIf()->SetPathId(DstPathId.LocalPathId);
        if (DstChangefeedPathId) {
            Alter.AddApplyIf()->SetPathId(DstChangefeedPathId);
        }
        return true;
    }

    void VerifyCreatedChangefeed() {
        auto describe = MakeHolder<TEvSchemeShard::TEvDescribeScheme>(TPathId(SchemeShardId, DstChangefeedPathId));
        describe->Record.MutableOptions()->SetShowPrivateTable(true);
        Send(PipeCache, new TEvPipeCache::TEvForward(describe.Release(), SchemeShardId));
        Become(&TThis::StateVerifyCreatedChangefeed);
    }

    STATEFN(StateVerifyCreatedChangefeed) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateVerifyCreatedChangefeed"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, HandleCreatedChangefeed);
            sFunc(TEvents::TEvWakeup, DescribeDst);
        default:
            return StateBase(ev);
        }
    }

    void HandleCreatedChangefeed(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto& record = ev->Get()->GetRecord();
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusSuccess:
            break;
        case NKikimrScheme::StatusPathDoesNotExist:
        case NKikimrScheme::StatusSchemeError:
        case NKikimrScheme::StatusAccessDenied:
        case NKikimrScheme::StatusInvalidParameter:
        case NKikimrScheme::StatusPreconditionFailed:
            return Error(record.GetStatus(),
                TStringBuilder() << "cannot describe destination changefeed: " << record.GetReason());
        default:
            return RetryDescribe();
        }
        const auto& path = record.GetPathDescription();
        const auto& stream = path.GetCdcStreamDescription();
        const auto& expected = ChangefeedEvent->GetChangefeedCreated();
        if (path.GetSelf().GetCreateTxId() != TxId || stream.GetName() != expected.GetName()
            || stream.GetMode() != expected.GetMode() || stream.GetFormat() != expected.GetFormat()
            || stream.GetVirtualTimestamps() != expected.GetVirtualTimestamps()
            || stream.GetResolvedTimestampsIntervalMs() != expected.GetResolvedTimestampsIntervalMs()
            || stream.GetSchemaChanges() != expected.GetSchemaChanges()
            || stream.GetUserSIDs() != expected.GetUserSIDs() || stream.GetTraceIds() != expected.GetTraceIds()
            || stream.GetPartitioningMode() != expected.GetPartitioningMode())
        {
            return Error(NKikimrScheme::StatusPreconditionFailed, "Destination changefeed does not match the replicated DDL");
        }
        if (expected.GetInitialScan() && stream.GetState() == NKikimrSchemeOp::ECdcStreamStateScan) {
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
            return;
        }
        if (stream.GetState() != NKikimrSchemeOp::ECdcStreamStateReady) {
            return Error(NKikimrScheme::StatusPreconditionFailed, "Destination changefeed did not reach Ready");
        }
        Success();
    }

    void Handle(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto& record = ev->Get()->GetRecord();
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusSuccess:
            break;
        case NKikimrScheme::StatusPathDoesNotExist:
        case NKikimrScheme::StatusSchemeError:
        case NKikimrScheme::StatusAccessDenied:
        case NKikimrScheme::StatusInvalidParameter:
        case NKikimrScheme::StatusPreconditionFailed:
            return Error(record.GetStatus(), TStringBuilder()
                << (Sequence == SequencePathIds.end() ? "cannot describe destination table: " : "cannot describe replica default sequence: ")
                << record.GetReason());
        default:
            return RetryDescribe();
        }

        const auto& self = record.GetPathDescription().GetSelf();
        if (Sequence != SequencePathIds.end()) {
            if (self.GetPathType() != NKikimrSchemeOp::EPathTypeSequence || self.GetSchemeshardId() != SchemeShardId
                || self.GetPathId() != Sequence->second || CanonizePath(record.GetPath()) != Sequence->first)
            {
                return Error(NKikimrScheme::StatusPreconditionFailed, "Replica default sequence generation changed");
            }
            ++Sequence;
            return DescribeNext();
        }
        if ((DesiredSchema.GetColumnConstraintsChanged() || DesiredSchema.HasPreviousPrimaryKeySize())
            && (self.GetSchemeshardId() != DstPathId.OwnerId || self.GetPathId() != DstPathId.LocalPathId
                || CanonizePath(record.GetPath()) != CanonizePath(DstPath)))
        {
            return Error(NKikimrScheme::StatusPreconditionFailed, "Replica table identity changed before column alteration");
        }
        const auto& table = record.GetPathDescription().GetTable();
        TString error;
        if (ChangefeedEvent) {
            if (!CheckAndBuildChangefeed(record.GetPathDescription(), record.GetPath(), error)) {
                return Error(NKikimrScheme::StatusPreconditionFailed, error);
            }
        } else if (ReadyIndex) {
            const auto status = CheckAndBuildIndexCompletion(table, record.GetPath(), error);
            if (status != NKikimrScheme::StatusSuccess) {
                return Error(status, error);
            }
        } else if (!CheckAndBuildAlter(table, error)) {
            return Error(NKikimrScheme::StatusPreconditionFailed, error);
        }

        if (DesiredSchema.HasTruncatedTableId()) {
            if (!CheckAndBuildTruncate(record.GetPathDescription(), record.GetPath(), error)) {
                return Error(NKikimrScheme::StatusPreconditionFailed, error);
            }
        } else if (DesiredSchema.GetColumnConstraintsChanged()) {
            if (!CheckColumnConstraints(table, record.GetPath(), error)) {
                return Error(NKikimrScheme::StatusPreconditionFailed, error);
            }
        } else if (!ChangefeedEvent && !DesiredSchema.HasPreviousPrimaryKeySize() && DesiredSchema.HasIndexes()
            && !CheckAndBuildIndexes(table, record.GetPath(), error))
        {
            return Error(NKikimrScheme::StatusPreconditionFailed, error);
        }

        if ((WaitingForRename || WaitingForIndexEvent) && IndexEventIssue) {
            return Error(NKikimrScheme::StatusPreconditionFailed, IndexEventIssue);
        }
        if (WaitingForRename) {
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
            return;
        }
        if (WaitingForIndexEvent) {
            auto result = MakeHolder<TEvPrivate::TEvSchemaChangeDstAlterResult>(ReplicationId, TargetId, TxId);
            result->WaitingForIndexEvent = true;
            Send(Parent, result.Release());
            return PassAway();
        }

        if (!HasChanges()) {
            if ((IsAsyncBuild() || IsColumnBuild() || IsConstraintValidation()) && !AlterCompletionConfirmed && TxId) {
                AsyncTablePath = record.GetPath();
                return PollBuild();
            }
            // SchemeShard publishes the new description at planning time,
            // before all destination shards finish ProposedWaitParts. The
            // persisted TxId may still own an in-flight DDL after recovery.
            // A fresh TxId that was never proposed has nothing to wait for.
            if (!AlterCompletionConfirmed && (StartedWithTxId || MayHaveProposedTxId)) {
                return SubscribeTx(TxId);
            }

            if (ChangefeedEvent && ChangefeedEvent->HasChangefeedCreated()) {
                return VerifyCreatedChangefeed();
            }
            return Success();
        }

        if (AlterCompletionConfirmed) {
            return Error(NKikimrScheme::StatusPreconditionFailed,
                TStringBuilder() << "destination schema differs after the DDL transaction completed: " << error);
        }

        if (StopBeforeTableChange && (HasTableChanges() || IsAsyncBuild())) {
            auto result = MakeHolder<TEvPrivate::TEvSchemaChangeDstAlterResult>(ReplicationId, TargetId, TxId);
            result->StoppedBeforeTableChange = true;
            Send(Parent, result.Release());
            return PassAway();
        }

        if (!TxId && IndexDropTxId && !ReplacingIndex() && !IndexDropComplete) {
            return SubscribeTx(IndexDropTxId);
        }

        if (!TxId) {
            // A no-op description must not leave an unproposed transaction id
            // in durable barrier state: recovery would wait for it forever.
            auto request = MakeHolder<TEvPrivate::TEvSchemaChangeDstAlterTxId>(ReplicationId, TargetId, AllocatedTxId);
            request->IndexDrop = ReplacingIndex();
            Send(Parent, request.Release());
            Become(&TThis::StatePersistTxId);
            return;
        }

        ProposeAlter();
    }

    template <class TRequest>
    void SendBuildRequest(THolder<TRequest> request) {
        request->Record.SetInternal(true);
        ReplicationPathId.ToProto(request->Record.MutableExpectedReplicationOwnerPathId());
        DstPathId.ToProto(request->Record.MutableExpectedTablePathId());
        Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), SchemeShardId, true));
        Become(&TThis::StateBuild);
    }

    void StartBuild() {
        if (IsConstraintValidation()) {
            NKikimrSetColumnConstraint::TSetColumnConstraintSettings settings;
            settings.SetTablePath(AsyncTablePath);
            for (const auto& column : IndexEvent->GetColumnConstraintsChanged().GetColumns()) {
                settings.AddNotNullColumns(column.GetName());
            }
            return SendBuildRequest(MakeHolder<TEvSetColumnConstraint::TEvCreateRequest>(TxId, Database, std::move(settings)));
        }

        NKikimrIndexBuilder::TIndexBuildSettings settings;
        settings.set_source_path(AsyncTablePath);
        if (IsColumnBuild()) {
            auto& build = *settings.mutable_column_build_operation();
            for (const auto& column : IndexEvent->GetColumnConstraintsChanged().GetColumns()) {
                auto& item = *build.add_column();
                item.SetColumnName(column.GetName());
                item.SetNotNull(column.GetNotNull());
                const auto* desired = FindIfPtr(DesiredSchema.GetColumns(), [&](const auto& c) {
                    return c.GetName() == column.GetName();
                });
                if (desired && desired->HasFamily() && desired->GetFamily() != DefaultFamilyName) {
                    item.SetFamily(desired->GetFamily());
                }
                *item.mutable_default_from_literal() = column.GetDefaultFromLiteral();
            }
        } else {
            const auto& definition = IndexEvent->GetIndexCreated().GetDefinition();
            auto& index = *settings.mutable_index();
            index.set_name(definition.GetName());
            index.mutable_global_async_index();
            index.mutable_index_columns()->Assign(definition.GetKeyColumnNames().begin(), definition.GetKeyColumnNames().end());
            index.mutable_data_columns()->Assign(definition.GetDataColumnNames().begin(), definition.GetDataColumnNames().end());
        }
        SendBuildRequest(MakeHolder<TEvIndexBuilder::TEvCreateRequest>(TxId, Database, std::move(settings)));
    }

    void PollBuild() {
        if (IsConstraintValidation()) {
            Send(PipeCache, new TEvPipeCache::TEvForward(
                new TEvSetColumnConstraint::TEvGetRequest(Database, TxId), SchemeShardId, true));
        } else {
            Send(PipeCache, new TEvPipeCache::TEvForward(
                new TEvIndexBuilder::TEvGetRequest(Database, TxId), SchemeShardId, true));
        }
        Become(&TThis::StateBuild);
    }

    STATEFN(StateBuild) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvIndexBuilder::TEvCreateResponse, Handle);
            hFunc(TEvIndexBuilder::TEvGetResponse, Handle);
            hFunc(TEvSetColumnConstraint::TEvCreateResponse, Handle);
            hFunc(TEvSetColumnConstraint::TEvGetResponse, Handle);
            sFunc(TEvents::TEvWakeup, PollBuild);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvIndexBuilder::TEvCreateResponse::TPtr& ev) {
        OnBuildCreated(ev->Get()->Record);
    }

    void Handle(TEvSetColumnConstraint::TEvCreateResponse::TPtr& ev) {
        OnBuildCreated(ev->Get()->Record);
    }

    template <class TRecord>
    void OnBuildCreated(const TRecord& record) {
        if (record.GetTxId() != TxId) {
            return;
        }
        switch (record.GetStatus()) {
        case Ydb::StatusIds::SUCCESS:
        case Ydb::StatusIds::ALREADY_EXISTS:
            return PollBuild();
        case Ydb::StatusIds::OVERLOADED:
        case Ydb::StatusIds::UNAVAILABLE:
            return RetryAllocate();
        default: {
            TStringBuilder reason;
            reason << "replica schema operation failed with " << Ydb::StatusIds::StatusCode_Name(record.GetStatus());
            if (record.IssuesSize()) {
                reason << ": " << record.GetIssues(0).message();
            }
            return Error(NKikimrScheme::StatusPreconditionFailed, reason);
        }
        }
    }

    void Handle(TEvIndexBuilder::TEvGetResponse::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        if (record.GetStatus() == Ydb::StatusIds::OVERLOADED || record.GetStatus() == Ydb::StatusIds::UNAVAILABLE) {
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
            return;
        }
        const auto& build = record.GetIndexBuild();
        const auto& settings = build.GetSettings();
        const bool sameOperation = IsColumnBuild()
            ? settings.has_column_build_operation() && std::equal(
                settings.column_build_operation().column().begin(), settings.column_build_operation().column().end(),
                IndexEvent->GetColumnConstraintsChanged().GetColumns().begin(),
                IndexEvent->GetColumnConstraintsChanged().GetColumns().end(), [](const auto& actual, const auto& expected) {
                    return actual.GetColumnName() == expected.GetName()
                        && actual.default_from_literal().SerializeAsString() == expected.GetDefaultFromLiteral().SerializeAsString();
                })
            : settings.index().has_global_async_index()
                && settings.index().name() == IndexEvent->GetIndexCreated().GetDefinition().GetName();
        if (record.GetStatus() != Ydb::StatusIds::SUCCESS || build.GetId() != TxId
            || settings.source_path() != AsyncTablePath || !sameOperation)
        {
            return Error(NKikimrScheme::StatusPreconditionFailed, "Lost replica column or index build");
        }
        switch (build.GetState()) {
        case Ydb::Table::IndexBuildState::STATE_DONE:
            AlterCompletionConfirmed = true;
            return DescribeDst();
        case Ydb::Table::IndexBuildState::STATE_PREPARING:
        case Ydb::Table::IndexBuildState::STATE_TRANSFERING_DATA:
        case Ydb::Table::IndexBuildState::STATE_APPLYING:
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
            return;
        default:
            return Error(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                << "Replica column or index build did not finish, build id " << TxId
                << ", state " << Ydb::Table::IndexBuildState::State_Name(build.GetState()));
        }
    }

    void Handle(TEvSetColumnConstraint::TEvGetResponse::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        if (record.GetStatus() == Ydb::StatusIds::OVERLOADED || record.GetStatus() == Ydb::StatusIds::UNAVAILABLE) {
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
            return;
        }
        const auto& operation = record.GetSetColumnConstraint();
        if (record.GetStatus() != Ydb::StatusIds::SUCCESS || operation.GetId() != TxId
            || operation.GetSettings().GetTablePath() != AsyncTablePath)
        {
            return Error(NKikimrScheme::StatusPreconditionFailed, "Lost replica NOT NULL validation");
        }
        switch (operation.GetState()) {
        case Ydb::Table::SetNotNullState::STATE_DONE:
            AlterCompletionConfirmed = true;
            return DescribeDst();
        case Ydb::Table::SetNotNullState::STATE_PREPARING:
        case Ydb::Table::SetNotNullState::STATE_VALIDATING:
        case Ydb::Table::SetNotNullState::STATE_APPLYING:
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
            return;
        default:
            return Error(NKikimrScheme::StatusPreconditionFailed, "NOT NULL validation failed on the replica");
        }
    }

    bool ReplacingIndex() const {
        return DesiredSchema.HasReplacedIndex() && Alter.HasDropIndex();
    }

    ui64 ProposalTxId() const {
        return TxId ? TxId : IndexDropTxId;
    }

    void ProposeAlter() {
        if (IsAsyncBuild() || IsColumnBuild() || IsConstraintValidation()) {
            return StartBuild();
        }
        auto ev = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ProposalTxId(), SchemeShardId);
        *ev->Record.AddTransaction() = Alter;
        MayHaveProposedTxId = true;
        Send(PipeCache, new TEvPipeCache::TEvForward(ev.Release(), SchemeShardId, true));
        Become(&TThis::StateProposeAlter);
    }

    STATEFN(StateProposeAlter) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateProposeAlter"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvModifySchemeTransactionResult, Handle);
            hFunc(TEvSchemeShard::TEvNotifyTxCompletionResult, Handle);
            sFunc(TEvents::TEvWakeup, AllocateTxId);
        default:
            return StateBase(ev);
        }
    }

    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        if (TxId && IndexDropTxId && record.GetTxId() == IndexDropTxId) {
            return;
        }
        if (ReplacingIndex() && (record.GetStatus() == NKikimrScheme::StatusPathDoesNotExist
            || record.GetStatus() == NKikimrScheme::StatusPreconditionFailed))
        {
            return SubscribeTx(IndexDropTxId);
        }
        switch (record.GetStatus()) {
        case NKikimrScheme::StatusAccepted:
            if (record.GetTxId() != ProposalTxId()) {
                return Error(NKikimrScheme::StatusSchemeError, "SchemeShard returned an unexpected transaction id");
            }
            return SubscribeTx(record.GetTxId());
        case NKikimrScheme::StatusMultipleModifications:
        case NKikimrScheme::StatusResourceExhausted:
            return RetryAllocate();
        case NKikimrScheme::StatusAlreadyExists:
            // A lost proposal result can race its own completed DDL. Never
            // treat this as success blindly: re-describe and release workers
            // only if the destination exactly matches DesiredSchema.
            MayHaveProposedTxId = true;
            return DescribeDst();
        default:
            if (record.GetReason().find("unable determine pool") != TString::npos) {
                TStringBuilder reason;
                reason << record.GetReason();
                for (const auto& family : DesiredSchema.GetFamilies()) {
                    if (family.HasMedia()) {
                        reason << "; family '" << family.GetName() << "' requires pool kind '"
                            << family.GetMedia() << "'";
                    }
                }
                return Error(record.GetStatus(), reason);
            }
            return Error(record.GetStatus(), record.GetReason());
        }
    }

    void SubscribeTx(ui64 txId) {
        Send(PipeCache, new TEvPipeCache::TEvForward(
            new TEvSchemeShard::TEvNotifyTxCompletion(txId), SchemeShardId));
        Become(&TThis::StateProposeAlter);
    }

    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev) {
        if (TxId && IndexDropTxId && ev->Get()->Record.GetTxId() == IndexDropTxId) {
            return;
        }
        if (ev->Get()->Record.GetTxId() != ProposalTxId()) {
            return Error(NKikimrScheme::StatusSchemeError,
                "SchemeShard completed an unexpected transaction id");
        }

        if (!TxId && IndexDropTxId) {
            IndexDropComplete = true;
            MayHaveProposedTxId = false;
            return AllocateTxId();
        }

        AlterCompletionConfirmed = true;
        // Re-describe before releasing workers. This makes replay after a
        // controller restart safe and catches an ambiguous completion result.
        DescribeDst();
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        if (ev->Get()->TabletId != SchemeShardId) {
            return;
        }
        RetryAllocate();
    }

    void Handle(TEvents::TEvUndelivered::TPtr&) {
        RetryAllocate();
    }

    void RetryDescribe() {
        Schedule(RetryInterval, new TEvents::TEvWakeup);
    }

    void RetryAllocate() {
        Become(&TThis::StateProposeAlter);
        Schedule(RetryInterval, new TEvents::TEvWakeup);
    }

    void Success() {
        auto result = MakeHolder<TEvPrivate::TEvSchemaChangeDstAlterResult>(ReplicationId, TargetId, TxId);
        result->DstIndexPathId = DstIndexPathId;
        result->DstChangefeedPathId = DstChangefeedPathId;
        result->NotReplicatedIndexes = std::move(NotReplicatedIndexes);
        Sort(result->NotReplicatedIndexes);
        Send(Parent, result.Release());
        PassAway();
    }

    void Error(NKikimrScheme::EStatus status, const TString& error) {
        const TString reason = TStringBuilder() << "destination table " << DstPathId.ToString()
            << ", source schema version " << DesiredSchema.GetSourceSchemaVersion() << ": " << error;
        YDB_LOG_ERROR("Schema change destination alter failed",
            {"status", status},
            {"reason", reason});
        Send(Parent, new TEvPrivate::TEvSchemaChangeDstAlterResult(ReplicationId, TargetId, TxId, status, reason));
        PassAway();
    }

    void PassAway() override {
        if (PipeCache) {
            Send(PipeCache, new TEvPipeCache::TEvUnlink(SchemeShardId));
        }
        TActorBootstrapped<TSchemaChangeDstAlterer>::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_ALTERER;
    }

    TSchemaChangeDstAlterer(
            const TActorId& parent,
            ui64 schemeShardId,
            ui64 rid,
            ui64 tid,
            TReplication::ETargetKind kind,
            const TPathId& dstPathId,
            const NKikimrReplication::TSchemaChange& desiredSchema,
            const TSchemaChangeDstAlterSettings& settings)
        : Parent(parent)
        , SchemeShardId(schemeShardId)
        , ReplicationId(rid)
        , TargetId(tid)
        , Kind(kind)
        , DstPathId(dstPathId)
        , DesiredSchema(desiredSchema)
        , LogPrefix(CreateActorLogPrefix("SchemaChangeDstAlterer", ReplicationId, TargetId))
        , TxId(settings.TxId)
        , IndexDropTxId(settings.IndexDropTxId)
        , StopBeforeTableChange(settings.StopBeforeTableChange)
        , GlobalConsistency(settings.GlobalConsistency)
        , ReadyIndex(settings.IndexName)
        , SnapshotTxId(settings.SnapshotTxId)
        , CancelIndex(settings.CancelIndex)
        , IndexPathId(settings.IndexPathId)
        , RequireIndexEvent(settings.RequireIndexEvent)
        , IndexEventIssue(settings.IndexEventIssue)
        , IndexEvent(settings.IndexEvent)
        , ChangefeedEvent(settings.ChangefeedEvent)
        , ChangefeedPathId(settings.ChangefeedPathId)
        , SequencePathIds(settings.SequencePathIds)
        , ReplicationPathId(settings.ReplicationPathId)
        , Database(settings.Database)
        , DstPath(settings.DstPath)
        , StartedWithTxId(settings.TxId != 0)
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        AllocateTxId();
    }

    STATEFN(StateBase) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateBase"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const ui64 SchemeShardId;
    const ui64 ReplicationId;
    const ui64 TargetId;
    const TReplication::ETargetKind Kind;
    const TPathId DstPathId;
    const NKikimrReplication::TSchemaChange DesiredSchema;
    NActors::NStructuredLog::TStructuredMessage LogPrefix;

    ui64 TxId = 0;
    ui64 IndexDropTxId = 0;
    bool IndexDropComplete = false;
    ui64 AllocatedTxId = 0;
    const bool StopBeforeTableChange;
    const bool GlobalConsistency;
    const TString ReadyIndex;
    const ui64 SnapshotTxId;
    const bool CancelIndex;
    const ui64 IndexPathId;
    const bool RequireIndexEvent;
    const TString IndexEventIssue;
    const std::shared_ptr<const NKikimrSchemeObjectEvents::TEvent> IndexEvent;
    const std::shared_ptr<const NKikimrSchemeObjectEvents::TEvent> ChangefeedEvent;
    const ui64 ChangefeedPathId;
    const THashMap<TString, ui64> SequencePathIds;
    THashMap<TString, ui64>::const_iterator Sequence = SequencePathIds.end();
    ui64 DstChangefeedPathId = 0;
    const TPathId ReplicationPathId;
    const TString Database;
    const TString DstPath;
    TString AsyncTablePath;
    bool WaitingForIndexEvent = false;
    bool WaitingForRename = false;
    ui64 DstIndexPathId = 0;
    const bool StartedWithTxId;
    bool MayHaveProposedTxId = false;
    bool AlterCompletionConfirmed = false;
    TVector<TString> NotReplicatedIndexes;
    TActorId PipeCache;
    NKikimrSchemeOp::TModifyScheme Alter;
    static constexpr auto RetryInterval = TDuration::Seconds(10);
};

IActor* CreateSchemaChangeDstAlterer(
        const TActorId& parent,
        ui64 schemeShardId,
        ui64 rid,
        ui64 tid,
        TReplication::ETargetKind kind,
        const TPathId& dstPathId,
        const NKikimrReplication::TSchemaChange& desiredSchema,
        const TSchemaChangeDstAlterSettings& settings)
{
    return new TSchemaChangeDstAlterer(parent, schemeShardId, rid, tid, kind, dstPathId, desiredSchema, settings);
}

}
