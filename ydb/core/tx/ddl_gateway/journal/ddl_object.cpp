#include "ddl_object.h"

#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/subdomains.pb.h>
#include <ydb/core/tx/schemeshard/tx_event_log/object_description.h>
#include <ydb/core/tx/schemeshard/user_attributes.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>

#include <optional>

namespace NKikimr::NDdlGateway {

namespace {

using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

constexpr TStringBuf ContinuousBackupStreamSuffix = "_continuousBackupImpl";

std::optional<NKikimrSchemeOp::EPathType> FindParentPathType(const NKikimrSchemeOp::TDirEntry& self) {
    switch (self.GetPathType()) {
        case NKikimrSchemeOp::EPathTypeTableIndex:
        case NKikimrSchemeOp::EPathTypeCdcStream:
            return NKikimrSchemeOp::EPathTypeTable;
        default:
            break;
    }
    switch (self.GetPathSubType()) {
        case NKikimrSchemeOp::EPathSubTypeSyncIndexImplTable:
        case NKikimrSchemeOp::EPathSubTypeAsyncIndexImplTable:
        case NKikimrSchemeOp::EPathSubTypeVectorKmeansTreeIndexImplTable:
        case NKikimrSchemeOp::EPathSubTypeFulltextIndexImplTable:
        case NKikimrSchemeOp::EPathSubTypeJsonIndexImplTable:
            return NKikimrSchemeOp::EPathTypeTableIndex;
        case NKikimrSchemeOp::EPathSubTypeStreamImpl:
            return NKikimrSchemeOp::EPathTypeCdcStream;
        default:
            return std::nullopt;
    }
}

bool IsServiceTable(const NKikimrSchemeOp::TTableDescription& table) {
    return table.GetIsBackup()
        || table.GetReplicationConfig().GetMode() == NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY;
}

bool IsReplica(const NKikimrSchemeOp::TPathDescription& description) {
    const auto& topicConfig = description.GetPersQueueGroup().GetPQTabletConfig();
    return topicConfig.GetPartitionConfig().HasMirrorFrom()
        || !topicConfig.GetReplicationSourceConsumer().empty()
        || description.GetSecretDescription().GetMode() == NKikimrSchemeOp::TSecretDescription::READ_ONLY;
}

bool IsServiceStream(const NKikimrSchemeOp::TCdcStreamDescription& stream) {
    return TStringBuf(stream.GetName()).EndsWith(ContinuousBackupStreamSuffix)
        || AnyOf(stream.GetUserAttributes(), [](const auto& attribute) {
            return attribute.GetKey() == NSchemeShard::ATTR_ASYNC_REPLICATION;
        });
}

TTxEventObject MakeTableChild(
    const TPathId& pathId,
    const TString& tablePath,
    const TString& name,
    NKikimrSchemeOp::EPathType pathType)
{
    TTxEventObject child;
    pathId.ToProto(child.MutablePathId());
    child.SetPath(TStringBuilder() << tablePath << "/" << name);
    child.SetPathType(pathType);
    child.SetParentPathType(NKikimrSchemeOp::EPathTypeTable);
    return child;
}

TVector<TTxEventObject> ParseTableChildren(const TString& tablePath, const NKikimrSchemeOp::TTableDescription& table) {
    TVector<TTxEventObject> children;
    for (const auto& index : table.GetTableIndexes()) {
        const TPathId pathId(index.GetPathOwnerId(), index.GetLocalPathId());
        children.push_back(MakeTableChild(pathId, tablePath, index.GetName(), NKikimrSchemeOp::EPathTypeTableIndex));
        children.back().SetIndexType(index.GetType());
    }
    for (const auto& stream : table.GetCdcStreams()) {
        const auto pathId = TPathId::FromProto(stream.GetPathId());
        children.push_back(MakeTableChild(pathId, tablePath, stream.GetName(), NKikimrSchemeOp::EPathTypeCdcStream));
        if (IsServiceStream(stream)) {
            children.back().SetIsServiceStream(true);
        }
    }
    return children;
}

}

TDdlObject ParseDdlObject(const NKikimrScheme::TEvDescribeSchemeResult& result) {
    const auto& description = result.GetPathDescription();
    const auto& self = description.GetSelf();

    TDdlObject described;
    auto& object = described.Object;
    TPathId(self.GetSchemeshardId(), self.GetPathId()).ToProto(object.MutablePathId());
    object.SetPath(result.GetPath());
    object.SetPathType(self.GetPathType());
    object.SetVersion(self.GetVersion().GetGeneralVersion());
    if (const auto parentPathType = FindParentPathType(self)) {
        object.SetParentPathType(*parentPathType);
    }
    if (description.HasTable()) {
        if (IsServiceTable(description.GetTable())) {
            object.SetIsServiceTable(true);
        }
        described.Children = ParseTableChildren(result.GetPath(), description.GetTable());
    }
    if (IsReplica(description)) {
        object.SetIsServiceObject(true);
    }
    if (description.HasTableIndex()) {
        object.SetIndexType(description.GetTableIndex().GetType());
    }
    if (description.HasCdcStreamDescription() && IsServiceStream(description.GetCdcStreamDescription())) {
        object.SetIsServiceStream(true);
    }
    if (description.HasExternalTableDescription()) {
        object.SetSourcePath(description.GetExternalTableDescription().GetDataSourcePath());
    }
    if (description.HasDomainDescription()) {
        described.DatabasePathId = TPathId::FromDomainKey(description.GetDomainDescription().GetDomainKey());
    }
    described.ParentLocalPathId = self.GetParentPathId();
    described.CreateTxId = self.GetCreateTxId();
    described.CreateStep = self.GetCreateStep();
    described.Description = description;
    return described;
}

void AddObjectWithDescription(TTxEvent& txEvent, TDdlObject described, NSchemeShard::ETxType txType) {
    if (!described.Object.GetIsServiceTable()) {
        for (const auto& field : NSchemeShard::ClearTxEventDescription(described.Description)) {
            txEvent.AddClearedFields(field);
        }
        *described.Object.MutableDescription() = std::move(described.Description);
    }
    if (txType != NSchemeShard::TxInvalid) {
        described.Object.SetTxType(static_cast<ui32>(txType));
    }
    *txEvent.AddObjects() = std::move(described.Object);
}

}
