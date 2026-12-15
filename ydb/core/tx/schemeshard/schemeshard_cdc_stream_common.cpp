#include "schemeshard_cdc_stream_common.h"

#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/scheme_object_events/events.h>
#include <ydb/core/scheme_object_events/protos/events.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_part.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>

#include <library/cpp/json/json_writer.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NSchemeShard::NCdcStreamAtTable {

TPathId GetReplicationOwner(const NKikimrSchemeOp::TModifyScheme& tx) {
    if (tx.GetInternal() && tx.HasExpectedReplicationOwnerPathId()
        && (AppData()->FeatureFlags.GetEnableSchemeObjectEvents() || tx.GetAlterCdcStream().HasGetReady()))
    {
        return TPathId::FromProto(tx.GetExpectedReplicationOwnerPathId());
    }
    return {};
}

void SetReplicationOwner(NKikimrSchemeOp::TModifyScheme& tx, const TPathId& owner) {
    if (owner && owner.OwnerId && owner.LocalPathId) {
        owner.ToProto(tx.MutableExpectedReplicationOwnerPathId());
        tx.SetInternal(true);
    }
}

static TVector<TPathId> ReplicationStreams(const TPathId& table, TOperationContext& context) {
    TVector<TPathId> result;
    for (const auto& [_, id] : context.SS->PathsById.at(table)->GetChildren()) {
        const auto& child = context.SS->PathsById.at(id);
        if (child->IsCdcStream() && !child->Dropped() && !child->PlannedToDrop() && child->AsyncReplication.IsDefined()) {
            result.push_back(id);
        }
    }
    return result;
}

void FillChangefeedSubscribers(const TPathId& table, TOperationContext& context,
        NKikimrSchemeObjectEvents::TChangefeedSubscribers& subscribers)
{
    for (const auto& id : ReplicationStreams(table, context)) {
        subscribers.AddStreamNames(context.SS->PathsById.at(id)->Name);
    }
}

void FillChangefeedBarrier(const TPathId& table, TOperationContext& context, TConstArrayRef<TPathId> changed,
        NKikimrTxDataShard::TChangefeedBarrier& barrier)
{
    const auto path = TPath::Init(table, context.SS);
    if (!context.SS->AreSchemeObjectEventsEnabledFor(path)) {
        return;
    }
    for (const auto& id : changed) {
        const auto& stream = context.SS->CdcStreams.at(id);
        const auto& settings = stream->AlterData ? *stream->AlterData : *stream;
        if (!context.SS->PathsById.at(id)->AsyncReplication.IsDefined()
            && settings.Mode != NKikimrSchemeOp::ECdcStreamModeRestoreIncrBackup)
        {
            barrier.AddChangefeedIds(id.LocalPathId);
        }
    }
    if (!barrier.ChangefeedIdsSize()) {
        return;
    }
    for (const auto& id : ReplicationStreams(table, context)) {
        if (context.SS->CdcStreams.at(id)->SchemaChanges) {
            barrier.AddStreamIds(id.LocalPathId);
        }
    }
}

bool IsIndexTypeSupportedForCdc(NKikimrSchemeOp::EIndexType type) {
    // Every index whose impl tables are maintained incrementally (and thus can be replicated
    // through the changefeeds of those impl tables).
    return type == NKikimrSchemeOp::EIndexTypeGlobal
        || type == NKikimrSchemeOp::EIndexTypeGlobalUnique
        || type == NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree
        || type == NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain
        || type == NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact
        || type == NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance
        || type == NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance
        || type == NKikimrSchemeOp::EIndexTypeGlobalHnsw
        || type == NKikimrSchemeOp::EIndexTypeGlobalJson
        || type == NKikimrSchemeOp::EIndexTypeGlobalJsonCompact;
}

bool HasCdcStreamOnImplTables(const TPath& indexPath) {
    for (const auto& [implTableName, implTablePathId] : indexPath.Base()->GetChildren()) {
        TPath implTable = indexPath.Child(implTableName);
        if (implTable.IsDeleted()) {
            continue;
        }
        for (const auto& [childName, childPathId] : implTable.Base()->GetChildren()) {
            TPath child = implTable.Child(childName);
            if (!child.IsDeleted() && child.IsCdcStream()) {
                return true;
            }
        }
    }
    return false;
}

bool SupportsIndexReplacement(TSchemeShard& ss, const TPath& indexPath) {
    const auto table = indexPath.Parent();
    if (!IsIndexTypeSupportedForCdc(ss.Indexes.at(indexPath->PathId)->Type) || !ss.AreSchemeObjectEventsEnabledFor(table)) {
        return false;
    }

    bool found = false;
    for (const auto& [_, id] : table->GetChildren()) {
        const auto& path = ss.PathsById.at(id);
        if (!path->IsCdcStream() || path->Dropped() || !path->AsyncReplication.IsDefined()) {
            continue;
        }
        const auto& attrs = path->AsyncReplication;
        if (!attrs.IsMap() || !attrs["supports_index_replacement"].GetBoolean()
            || !attrs["id"].GetString() || !attrs["path"].GetString()
            || !ss.CdcStreams.contains(id) || !ss.CdcStreams.at(id)->SchemaChanges)
        {
            return false;
        }
        found = true;
    }
    return found;
}

static bool StreamAcknowledged(TSchemeShard& ss, const TPath& stream) {
    const auto topic = stream.Child("streamImpl");
    if (stream.IsUnderOperation() || !ss.CdcStreams.contains(stream->PathId)
        || ss.CdcStreams.at(stream->PathId)->State != NKikimrSchemeOp::ECdcStreamStateReady
        || !topic.IsResolved() || topic.IsDeleted() || topic.IsUnderOperation()
        || !ss.Topics.contains(topic->PathId) || ss.Topics.at(topic->PathId)->AlterData)
    {
        return false;
    }
    const auto txId = ui64(topic->CreateTxId);
    return txId && txId == ui64(stream->CreateTxId)
        && AnyOf(ss.Topics.at(topic->PathId)->GetTabletConfig().GetConsumers(), [txId](const auto& consumer) {
            return consumer.GetName() == "replicationConsumer" && consumer.GetReplicaSchemaReadyFor() == txId;
        });
}

bool CanMoveIndexStreams(TSchemeShard& ss, const TPath& indexPath) {
    if (!SupportsIndexReplacement(ss, indexPath)) {
        return !HasCdcStreamOnImplTables(indexPath);
    }

    const auto table = indexPath.Parent();
    for (const auto& [name, streamId] : table->GetChildren()) {
        const auto& path = ss.PathsById.at(streamId);
        if (path->IsCdcStream() && !path->Dropped() && path->AsyncReplication.IsDefined()
            && !StreamAcknowledged(ss, table.Child(name)))
        {
            return false;
        }
    }

    for (const auto& [name, _] : indexPath->GetChildren()) {
        const auto impl = indexPath.Child(name);
        if (impl.IsDeleted()) {
            continue;
        }
        THashSet<std::pair<TString, TString>> expected;
        for (const auto& [baseStreamName, streamId] : table->GetChildren()) {
            const auto& path = ss.PathsById.at(streamId);
            if (path->IsCdcStream() && !path->Dropped() && path->AsyncReplication.IsDefined()) {
                const auto& attrs = path->AsyncReplication;
                expected.emplace(attrs["id"].GetString(), attrs["path"].GetString() + "/" + indexPath.LeafName() + "/" + name);
            }
        }
        for (const auto& [streamName, streamId] : impl->GetChildren()) {
            const auto stream = impl.Child(streamName);
            if (stream.IsDeleted() || !stream.IsCdcStream()) {
                continue;
            }

            const auto& attrs = stream->AsyncReplication;
            if (!attrs.IsMap() || !attrs["supports_index_replacement"].GetBoolean()
                || !expected.erase(std::make_pair(attrs["id"].GetString(), attrs["path"].GetString()))
                || !StreamAcknowledged(ss, stream))
            {
                return false;
            }
        }
        if (!expected.empty()) {
            return false;
        }
    }
    return true;
}

static TString RetirementKey(const TPath& successor) {
    return TStringBuilder() << NSchemeObjectEvents::RetiredIndexAttribute << successor->PathId.LocalPathId;
}

static void UpdateRetirement(TOperationContext& context, NIceDb::TNiceDb& db, const TPathId& streamId,
        TTxId txId, const TString& key, const TString& value)
{
    auto& ss = *context.SS;
    const auto& stream = ss.PathsById.at(streamId);
    const auto update = [&](const TUserAttributes& attrs) {
        auto updated = attrs.CreateNextVersion();
        if (value) {
            updated->Attrs[key] = value;
        } else {
            updated->Attrs.erase(key);
        }
        return updated;
    };
    const auto pending = stream->UserAttrs->AlterData;
    if (pending) {
        ss.PersistRemoveUserAttributesAlter(db, stream);
    }
    stream->UserAttrs->AlterData = update(*stream->UserAttrs);
    ss.ApplyAndPersistUserAttrs(db, streamId);
    if (pending) {
        stream->UserAttrs->AlterData = update(*pending);
        ss.PersistAlterUserAttributes(db, streamId);
    }
    ss.ClearDescribePathCaches(stream);
    ss.ClearDescribePathCaches(ss.PathsById.at(stream->ParentPathId));
    context.OnComplete.PublishToSchemeBoard(TOperationId(txId, 0), streamId);
    context.OnComplete.PublishToSchemeBoard(TOperationId(txId, 0), stream->ParentPathId);
}

void RecordIndexRetirement(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& successor, TStepId step) {
    auto& ss = *context.SS;
    const auto table = successor.Parent();
    const auto txId = successor->CreateTxId;
    for (const auto& subscriber : ReplicationStreams(table->PathId, context)) {
        const auto& base = ss.PathsById.at(subscriber);
        const auto& attrs = base->AsyncReplication;
        NJson::TJsonValue receipt;
        TOperationId part(txId, 0);
        while (const auto* state = ss.FindTx(part)) {
            ++part.second;
            if (state->TxType != TTxState::TxDropCdcStream) {
                continue;
            }
            const auto& stream = ss.PathsById.at(state->TargetPathId);
            const auto& impl = ss.PathsById.at(stream->ParentPathId);
            const auto& old = ss.PathsById.at(impl->ParentPathId);
            const auto& owner = stream->AsyncReplication;
            if (!old->IsTableIndex() || old->ParentPathId != table->PathId || !owner.IsMap()
                || owner["id"].GetString() != attrs["id"].GetString()
                || owner["path"].GetString() != attrs["path"].GetString() + "/" + old->Name + "/" + impl->Name)
            {
                continue;
            }
            receipt["name"] = old->Name;
            receipt["index"] = old->PathId.LocalPathId;
            receipt["streams"][stream->Name] = ui64(stream->CreateTxId);
        }
        if (!receipt.IsMap()) {
            continue;
        }
        receipt["base"] = ui64(base->CreateTxId);
        receipt["step"] = ui64(step);
        receipt["tx"] = ui64(txId);
        UpdateRetirement(context, db, subscriber, txId, RetirementKey(successor), NJson::WriteJson(receipt, false));
    }
}

void ForgetIndexRetirement(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& stream) {
    const auto& owner = stream->AsyncReplication;
    if (!owner.IsMap() || !owner["supports_index_replacement"].GetBoolean()) {
        return;
    }
    const auto index = stream.Parent().Parent();
    if (!index.IsTableIndex()) {
        return;
    }
    const auto key = RetirementKey(index);
    for (const auto& subscriber : ReplicationStreams(index.Parent()->PathId, context)) {
        const auto& base = context.SS->PathsById.at(subscriber);
        const auto& attrs = base->AsyncReplication;
        if (!base->UserAttrs->Attrs.contains(key) || owner["id"].GetString() != attrs["id"].GetString()
            || owner["path"].GetString() != attrs["path"].GetString() + "/" + index.LeafName() + "/" + stream.Parent().LeafName())
        {
            continue;
        }
        UpdateRetirement(context, db, subscriber, stream->CreateTxId, key, {});
    }
}

bool CheckIndexBaseLock(const NKikimrSchemeOp::TModifyScheme& tx, const TPath& workingDirPath,
    TOperationContext& context, TString& errStr)
{
    if (!workingDirPath.IsTableIndex()) {
        return true;
    }

    auto guarded = tx;
    MaybeGuardIndexWithBaseCdcScanLock(guarded, workingDirPath, context);
    return context.SS->CheckLocks(workingDirPath.Parent().Base()->PathId, guarded, errStr);
}

void MaybeGuardIndexWithBaseCdcScanLock(
    NKikimrSchemeOp::TModifyScheme& tx,
    const TPath& indexPath,
    TOperationContext& context)
{
    const auto index = context.SS->Indexes.at(indexPath.Base()->PathId);
    const bool readySupportedIndex = index->State == NKikimrSchemeOp::EIndexStateReady
        && IsIndexTypeSupportedForCdc(index->Type);
    const bool idleIndex = !index->AlterData && !indexPath.IsUnderOperation();

    if (!readySupportedIndex || !idleIndex) {
        return;
    }

    const auto basePath = indexPath.Parent();

    if (basePath.IsUnderOperation()) {
        return;
    }

    const auto baseId = basePath.Base()->PathId;
    const auto lock = context.SS->LockedPaths.find(baseId);
    const bool hasLock = lock != context.SS->LockedPaths.end();
    const auto snapshots = context.SS->TablesWithSnapshots.find(baseId);
    const bool hasSnapshots = snapshots != context.SS->TablesWithSnapshots.end();

    if (!hasLock || !hasSnapshots) {
        return;
    }

    bool matchingSnapshot = false;
    for (const auto& snap: snapshots->second) {
        if (snap == lock->second && context.SS->SnapshotsStepIds.contains(snap)) {
            matchingSnapshot = true;
            break;
        }
    }

    if (!matchingSnapshot) {
        return;
    }

    for (const auto& [name, childId] : basePath.Base()->GetChildren()) {
        const auto child = context.SS->PathsById.at(childId);
        const bool liveCdcStream = child->IsCdcStream() && !child->Dropped();
        const bool ownsLock = child->CreateTxId == lock->second;
        const bool idleStream = child->PathState == NKikimrSchemeOp::EPathStateNoChanges;

        if (!liveCdcStream || !ownsLock || !idleStream) {
            continue;
        }

        const auto stream = context.SS->CdcStreams.at(childId);
        if (stream->State == TCdcStreamInfo::EState::ECdcStreamStateScan) {
            // The index CDC operation owns only its implementation table's lock
            // and snapshot. Borrow the verified base scan guard for the index
            // metadata update, without changing or releasing the base lock.
            tx.MutableLockGuard()->SetOwnerTxId(ui64(lock->second));
            return;
        }
    }
}

void FillNotice(const TPathId& pathId, TOperationContext& context, NKikimrTxDataShard::TCreateCdcStreamNotice& notice) {
    Y_ABORT_UNLESS(context.SS->PathsById.contains(pathId));
    auto path = context.SS->PathsById.at(pathId);

    Y_ABORT_UNLESS(context.SS->Tables.contains(pathId));
    auto table = context.SS->Tables.at(pathId);

    pathId.ToProto(notice.MutablePathId());
    notice.SetTableSchemaVersion(table->AlterVersion + 1);

    bool found = false;
    for (const auto& [childName, childPathId] : path->GetChildren()) {
        Y_ABORT_UNLESS(context.SS->PathsById.contains(childPathId));
        auto childPath = context.SS->PathsById.at(childPathId);

        if (!childPath->IsCdcStream() || childPath->Dropped()) {
            continue;
        }

        Y_ABORT_UNLESS(context.SS->CdcStreams.contains(childPathId));
        auto stream = context.SS->CdcStreams.at(childPathId);

        if (stream->State != TCdcStreamInfo::EState::ECdcStreamStateInvalid) {
            continue;
        }

        Y_VERIFY_S(!found, "Too many cdc streams are planned to create"
            << ": found# " << TPathId::FromProto(notice.GetStreamDescription().GetPathId())
            << ", another# " << childPathId);
        found = true;

        Y_ABORT_UNLESS(stream->AlterData);
        context.SS->DescribeCdcStream(childPathId, childName, stream->AlterData, *notice.MutableStreamDescription());

        if (stream->AlterData->State == TCdcStreamInfo::EState::ECdcStreamStateScan) {
            notice.SetSnapshotName("ChangefeedInitialScan");
        }
    }
}

void CheckWorkingDirOnPropose(const TPath::TChecker& checks, bool isTableIndex) {
    checks
        .NotUnderDomainUpgrade()
        .IsAtLocalSchemeShard()
        .IsResolved()
        .NotDeleted()
        .IsLikeDirectory()
        .NotUnderDeleting();

    if (checks && !isTableIndex) {
        checks.IsCommonSensePath();
    }
}

void CheckSrcDirOnPropose(
    const TPath::TChecker& checks,
    const TPath& path,
    TTxId op,
    bool internal,
    TPathId owner)
{
    checks
        .NotEmpty()
        .NotUnderDomainUpgrade()
        .IsAtLocalSchemeShard()
        .IsResolved()
        .NotDeleted()
        .IsTable()
        .NotUnderDeleting();

    if (checks) {
        if (!internal || owner || !path.IsImportingReplica()) {
            checks.NotAsyncReplicaTableUnlessOwnedBy(owner, false);
        }

        if (!path.IsInsideTableIndexPath(false)) {
            checks.IsCommonSensePath();
        }

        if (op != InvalidTxId) {
            checks.IsUnderTheSameOperation(op); // lock op
        } else {
            checks.NotUnderOperation();
        }
    }
}

}
