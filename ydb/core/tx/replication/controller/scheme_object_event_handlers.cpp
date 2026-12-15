#include "scheme_object_event_handlers.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/protos/subdomains.pb.h>
#include <ydb/core/protos/yql_translation_settings.pb.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/library/naming_conventions/scheme_object_names.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

namespace NKikimr::NReplication::NController {

namespace {

NKikimrSchemeOp::TModifyScheme MakeOperation(NKikimrSchemeOp::EOperationType type, const TString& dstPath) {
    NKikimrSchemeOp::TModifyScheme tx;
    tx.SetOperationType(type);
    tx.SetWorkingDir(TString(ExtractParent(dstPath)));
    return tx;
}

class TGrantsAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        const auto& change = event.HasDatabaseGrantsAltered() ? event.GetDatabaseGrantsAltered() : event.GetGrantsAltered();
        const auto& acl = change.GetAcl();
        NACLib::TDiffACL diff;
        diff.SetInterruptInheritance(acl.GetInterruptInheritance());
        diff.ClearAccess();
        for (const auto& ace : acl.GetACE()) {
            diff.AddAccess(ace);
        }

        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpModifyACL, dstPath);
        auto& modify = *tx.MutableModifyACL();
        modify.SetName(TString(ExtractBase(dstPath)));
        modify.SetDiffACL(diff.SerializeAsString());
        return tx;
    }
};

class TOwnerAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpModifyACL, dstPath);
        auto& modify = *tx.MutableModifyACL();
        modify.SetName(TString(ExtractBase(dstPath)));
        const auto& change = event.HasDatabaseOwnerAltered() ? event.GetDatabaseOwnerAltered() : event.GetOwnerAltered();
        modify.SetNewOwner(change.GetOwner());
        return tx;
    }
};

class TUserAttributesAlteredHandler: public ISchemeObjectEventHandler {
    static constexpr TStringBuf SystemAttributePrefix = "__";

    static bool IsSystemAttribute(const TString& key) {
        return key.StartsWith(SystemAttributePrefix);
    }

public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription& dst) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterUserAttributes, dstPath);
        auto& alter = *tx.MutableAlterUserAttributes();
        alter.SetPathName(TString(ExtractBase(dstPath)));

        THashSet<TString> keys;
        const auto& change = event.HasDatabaseUserAttributesAltered()
            ? event.GetDatabaseUserAttributesAltered() : event.GetUserAttributesAltered();
        for (const auto& attr : change.GetAttributes()) {
            if (IsSystemAttribute(attr.GetKey())) {
                continue;
            }
            keys.insert(attr.GetKey());
            auto& item = *alter.AddUserAttributes();
            item.SetKey(attr.GetKey());
            item.SetValue(attr.GetValue());
        }

        for (const auto& attr : dst.GetUserAttributes()) {
            if (!IsSystemAttribute(attr.GetKey()) && !keys.contains(attr.GetKey())) {
                alter.AddUserAttributes()->SetKey(attr.GetKey());
            }
        }

        return tx;
    }
};

class TDirectoryCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpMkDir, dstPath);
        tx.MutableMkDir()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TDirectoryDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpRmDir, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TDatabaseEventHandler: public ISchemeObjectEventHandler {
public:
    bool RequiresDatabaseRoot() const final {
        return true;
    }
};

class TUserCreatedHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterLogin);
        tx.SetWorkingDir(dstPath);
        const auto& change = event.GetUserCreated();
        auto& login = *tx.MutableAlterLogin()->MutableCreateUser();
        login.SetUser(change.GetUser());
        login.SetCanLogin(change.GetCanLogin());
        return tx;
    }
};

class TUserAlteredHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterLogin);
        tx.SetWorkingDir(dstPath);
        const auto& change = event.GetUserAltered();
        auto& login = *tx.MutableAlterLogin()->MutableModifyUser();
        login.SetUser(change.GetUser());
        login.SetCanLogin(change.GetCanLogin());
        return tx;
    }
};

class TUserDroppedHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterLogin);
        tx.SetWorkingDir(dstPath);
        const auto& change = event.GetUserDropped();
        auto& login = *tx.MutableAlterLogin()->MutableRemoveUser();
        login.SetUser(change.GetUser());
        login.SetMissingOk(true);
        return tx;
    }
};

class TGroupCreatedHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterLogin);
        tx.SetWorkingDir(dstPath);
        const auto& change = event.GetGroupCreated();
        auto& login = *tx.MutableAlterLogin()->MutableCreateGroup();
        login.SetGroup(change.GetGroup());
        return tx;
    }
};

class TGroupAlteredHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterLogin);
        tx.SetWorkingDir(dstPath);
        const auto& change = event.GetGroupAltered();
        if (change.GetAdd()) {
            auto& add = *tx.MutableAlterLogin()->MutableAddGroupMembership();
            add.SetGroup(change.GetGroup());
            add.SetMember(change.GetMember());
        } else {
            auto& remove = *tx.MutableAlterLogin()->MutableRemoveGroupMembership();
            remove.SetGroup(change.GetGroup());
            remove.SetMember(change.GetMember());
        }
        return tx;
    }
};

class TGroupDroppedHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterLogin);
        tx.SetWorkingDir(dstPath);
        const auto& change = event.GetGroupDropped();
        auto& login = *tx.MutableAlterLogin()->MutableRemoveGroup();
        login.SetGroup(change.GetGroup());
        login.SetMissingOk(true);
        return tx;
    }
};

class TViewCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateView, dstPath);
        const auto& change = event.GetViewCreated();
        auto& view = *tx.MutableCreateView();
        view.SetName(TString(ExtractBase(dstPath)));
        view.SetQueryText(change.GetQueryText());
        auto& settings = *view.MutableCapturedContext();
        if (change.HasPathPrefix()) {
            settings.SetPathPrefix(change.GetPathPrefix());
        }
        if (change.HasSyntaxVersion()) {
            settings.SetSyntaxVersion(change.GetSyntaxVersion());
        }
        if (change.HasAnsiLexer()) {
            settings.SetAnsiLexer(change.GetAnsiLexer());
        }
        if (change.HasPgParser()) {
            settings.SetPgParser(change.GetPgParser());
        }
        settings.MutablePragmas()->CopyFrom(change.GetPragmas());
        return tx;
    }
};

class TViewDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropView, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TSequenceCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateSequence, dstPath);
        const auto& change = event.GetSequenceCreated();
        auto& sequence = *tx.MutableSequence();
        sequence.SetName(TString(ExtractBase(dstPath)));
        sequence.SetMinValue(change.GetMinValue());
        sequence.SetMaxValue(change.GetMaxValue());
        sequence.SetStartValue(change.GetStartValue());
        sequence.SetCache(change.GetCache());
        sequence.SetIncrement(change.GetIncrement());
        sequence.SetCycle(change.GetCycle());
        sequence.SetDataType(change.GetDataType());
        if (change.HasNextValue()) {
            sequence.MutableSetVal()->SetNextValue(change.GetNextValue());
            sequence.MutableSetVal()->SetNextUsed(change.GetNextUsed());
        }
        return tx;
    }
};

class TSequenceAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterSequence, dstPath);
        const auto& change = event.GetSequenceAltered();
        auto& sequence = *tx.MutableSequence();
        sequence.SetName(TString(ExtractBase(dstPath)));
        sequence.SetMinValue(change.GetMinValue());
        sequence.SetMaxValue(change.GetMaxValue());
        sequence.SetStartValue(change.GetStartValue());
        sequence.SetCache(change.GetCache());
        sequence.SetIncrement(change.GetIncrement());
        sequence.SetCycle(change.GetCycle());
        sequence.SetDataType(change.GetDataType());
        if (change.HasNextValue()) {
            sequence.SetRestart(true);
            sequence.MutableSetVal()->SetNextValue(change.GetNextValue());
            sequence.MutableSetVal()->SetNextUsed(change.GetNextUsed());
        }
        return tx;
    }
};

class TSequenceDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropSequence, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TBlockStoreVolumeCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateBlockStoreVolume, dstPath);
        auto& volume = *tx.MutableCreateBlockStoreVolume();
        volume.SetName(TString(ExtractBase(dstPath)));
        volume.MutableVolumeConfig()->CopyFrom(event.GetBlockStoreVolumeCreated().GetConfig());
        volume.MutableVolumeConfig()->ClearVersion();
        volume.MutableVolumeConfig()->ClearStoragePoolName();
        volume.MutableVolumeConfig()->ClearChannelProfileId();
        volume.MutableVolumeConfig()->DiscardUnknownFields();
        return tx;
    }
};

class TBlockStoreVolumeAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription& dst) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterBlockStoreVolume, dstPath);
        const auto& current = dst.GetBlockStoreVolumeDescription();
        auto& volume = *tx.MutableAlterBlockStoreVolume();
        volume.SetName(TString(ExtractBase(dstPath)));
        volume.SetPathId(dst.GetSelf().GetPathId());
        auto& config = *volume.MutableVolumeConfig();
        config.CopyFrom(event.GetBlockStoreVolumeAltered().GetConfig());
        config.DiscardUnknownFields();
        if (current.GetVolumeConfig().GetTabletVersion() == 3) {
            config.ClearDiskId();
        }
        config.SetVersion(current.GetAlterVersion());
        config.ClearBlockSize();
        config.ClearStripeSize();
        config.ClearTabletVersion();
        config.ClearStoragePoolName();
        config.ClearChannelProfileId();
        if (current.GetVolumeConfig().GetStorageMediaKind()) {
            config.ClearStorageMediaKind();
        }
        return tx;
    }
};

class TBlockStoreVolumeAssignedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAssignBlockStoreVolume, dstPath);
        auto& assignment = *tx.MutableAssignBlockStoreVolume();
        assignment.SetName(TString(ExtractBase(dstPath)));
        assignment.SetTokenVersion(event.GetBlockStoreVolumeAssigned().GetTokenVersion() - 1);
        return tx;
    }
};

class TFileStoreCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateFileStore, dstPath);
        auto& store = *tx.MutableCreateFileStore();
        store.SetName(TString(ExtractBase(dstPath)));
        store.MutableConfig()->CopyFrom(event.GetFileStoreCreated().GetConfig());
        store.MutableConfig()->DiscardUnknownFields();
        store.MutableConfig()->ClearVersion();
        return tx;
    }
};

class TFileStoreAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription& dst) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterFileStore, dstPath);
        auto& store = *tx.MutableAlterFileStore();
        store.SetName(TString(ExtractBase(dstPath)));
        store.SetPathId(dst.GetSelf().GetPathId());
        auto& config = *store.MutableConfig();
        config.CopyFrom(event.GetFileStoreAltered().GetConfig());
        config.DiscardUnknownFields();
        config.ClearBlockSize();
        config.SetVersion(dst.GetFileStoreDescription().GetVersion());
        return tx;
    }
};

class TSolomonVolumeCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateSolomonVolume, dstPath);
        const auto& change = event.GetSolomonVolumeCreated();
        auto& volume = *tx.MutableCreateSolomonVolume();
        volume.SetName(TString(ExtractBase(dstPath)));
        volume.SetPartitionCount(change.GetPartitionCount());
        if (change.GetStorageConfig().ChannelSize()) {
            volume.MutableStorageConfig()->CopyFrom(change.GetStorageConfig());
        } else {
            volume.SetChannelProfileId(0);
        }
        return tx;
    }
};

class TSolomonVolumeAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterSolomonVolume, dstPath);
        const auto& change = event.GetSolomonVolumeAltered();
        auto& volume = *tx.MutableAlterSolomonVolume();
        volume.SetName(TString(ExtractBase(dstPath)));
        volume.SetPartitionCount(change.GetPartitionCount());
        volume.SetUpdateChannelsBinding(change.GetUpdateChannelsBinding());
        if (change.GetStorageConfig().ChannelSize()) {
            volume.MutableStorageConfig()->CopyFrom(change.GetStorageConfig());
        } else {
            volume.SetChannelProfileId(0);
        }
        return tx;
    }
};

class TBlobDepotCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateBlobDepot, dstPath);
        auto& depot = *tx.MutableBlobDepot();
        depot.SetName(TString(ExtractBase(dstPath)));
        const auto& change = event.GetBlobDepotCreated();
        if (change.HasName()) {
            depot.MutableConfig()->SetName(change.GetName());
        }
        for (const auto& channel : change.GetChannels()) {
            auto& profile = *depot.MutableConfig()->AddChannelProfiles();
            profile.SetStoragePoolKind(channel.GetStoragePoolKind());
            profile.SetChannelKind(channel.GetChannelKind());
            profile.SetCount(channel.GetCount());
        }
        return tx;
    }
};

class TRtmrVolumeCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateRtmrVolume, dstPath);
        auto& volume = *tx.MutableCreateRtmrVolume();
        volume.SetName(TString(ExtractBase(dstPath)));
        volume.SetPartitionsCount(event.GetRtmrVolumeCreated().PartitionsSize());
        for (const auto& partition : event.GetRtmrVolumeCreated().GetPartitions()) {
            auto& part = *volume.AddPartitions();
            part.SetPartitionId(partition.GetPartitionId());
            part.SetBusKey(partition.GetBusKey());
        }
        return tx;
    }
};

class TTestShardSetCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateTestShardSet, dstPath);
        const auto& change = event.GetTestShardSetCreated();
        auto& shards = *tx.MutableCreateTestShardSet();
        shards.SetName(TString(ExtractBase(dstPath)));
        shards.SetCount(change.GetCount());
        shards.MutableStorageConfig()->CopyFrom(change.GetStorageConfig());
        shards.MutableCmdInitialize()->CopyFrom(change.GetCmdInitialize());
        shards.MutableCmdInitialize()->DiscardUnknownFields();
        return tx;
    }
};

class TDropServiceObjectHandler: public ISchemeObjectEventHandler {
public:
    explicit TDropServiceObjectHandler(NKikimrSchemeOp::EOperationType type)
        : Type(type)
    {}

    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription& dst) const override
    {
        auto tx = MakeOperation(Type, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        if (Type != NKikimrSchemeOp::ESchemeOpDropTestShardSet) {
            tx.MutableDrop()->SetId(dst.GetSelf().GetPathId());
        }
        if (Type == NKikimrSchemeOp::ESchemeOpDropBlockStoreVolume) {
            tx.MutableDropBlockStoreVolume()->SetFillGeneration(event.GetBlockStoreVolumeDropped().GetFillGeneration());
        }
        return tx;
    }

private:
    const NKikimrSchemeOp::EOperationType Type;
};

class TCoordinationNodeCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateKesus, dstPath);
        auto& node = *tx.MutableKesus();
        node.SetName(TString(ExtractBase(dstPath)));
        node.MutableConfig()->CopyFrom(event.GetCoordinationNodeCreated().GetConfig());
        node.MutableConfig()->clear_path();
        return tx;
    }
};

class TCoordinationNodeAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterKesus, dstPath);
        auto& node = *tx.MutableKesus();
        node.SetName(TString(ExtractBase(dstPath)));
        node.MutableConfig()->CopyFrom(event.GetCoordinationNodeAltered().GetConfig());
        node.MutableConfig()->clear_path();
        return tx;
    }
};

class TCoordinationNodeDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropKesus, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TResourcePoolCreatedHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateResourcePool);
        tx.SetWorkingDir(dstPath + "/.metadata/workload_manager/pools");
        const auto& change = event.GetResourcePoolCreated();
        auto& pool = *tx.MutableCreateResourcePool();
        pool.SetName(change.GetName());
        *pool.MutableProperties()->MutableProperties() = change.GetProperties();
        return tx;
    }
};

class TResourcePoolAlteredHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterResourcePool);
        tx.SetWorkingDir(dstPath + "/.metadata/workload_manager/pools");
        const auto& change = event.GetResourcePoolAltered();
        auto& pool = *tx.MutableCreateResourcePool();
        pool.SetName(change.GetName());
        *pool.MutableProperties()->MutableProperties() = change.GetProperties();
        return tx;
    }
};

class TResourcePoolDroppedHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpDropResourcePool);
        tx.SetWorkingDir(dstPath + "/.metadata/workload_manager/pools");
        tx.MutableDrop()->SetName(event.GetResourcePoolDropped().GetName());
        return tx;
    }
};

class TClassifierHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription& dst) const override
    {
        const auto& domain = dst.GetDomainDescription();
        const auto& key = domain.GetDomainKey();
        const auto& resources = domain.GetResourcesDomainKey();
        const bool serverless = domain.HasResourcesDomainKey()
            && (resources.GetSchemeShard() != key.GetSchemeShard() || resources.GetPathId() != key.GetPathId());
        NKikimrSchemeObjectEvents::TApplyClassifier request;
        request.SetDatabase(dstPath);
        request.SetDatabaseId(CreateDatabaseId(dstPath, serverless, TPathId(key.GetSchemeShard(), key.GetPathId())));
        request.MutableEvent()->CopyFrom(event);
        return request;
    }
};

class TSysViewCreatedHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateSysView);
        tx.SetWorkingDir(dstPath + "/.sys");
        const auto& change = event.GetSysViewCreated();
        tx.MutableCreateSysView()->SetName(change.GetName());
        tx.MutableCreateSysView()->SetType(change.GetType());
        return tx;
    }
};

class TSysViewDroppedHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpDropSysView);
        tx.SetWorkingDir(dstPath + "/.sys");
        tx.MutableDrop()->SetName(event.GetSysViewDropped().GetName());
        return tx;
    }
};

class TBackupCollectionCreatedHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateBackupCollection);
        tx.SetWorkingDir(dstPath);
        const auto& change = event.GetBackupCollectionCreated();
        auto& collection = *tx.MutableCreateBackupCollection();
        collection.SetName(".backups/collections/" + change.GetName());
        collection.SetPrefix(dstPath);
        collection.MutableCluster();
        if (change.GetDatabase()) {
            collection.MutableDatabase();
        } else {
            auto& tables = *collection.MutableExplicitEntryList();
            for (const auto& path : change.GetTables()) {
                auto& table = *tables.AddEntries();
                table.SetType(NKikimrSchemeOp::TBackupCollectionDescription::TBackupEntry::ETypeTable);
                table.SetPath(dstPath + "/" + path);
            }
        }
        return tx;
    }
};

class TBackupCollectionDroppedHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpDropBackupCollection);
        tx.SetWorkingDir(dstPath + "/.backups/collections");
        tx.MutableDropBackupCollection()->SetName(event.GetBackupCollectionDropped().GetName());
        return tx;
    }
};

class TExternalDataSourceCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateExternalDataSource, dstPath);
        const auto& change = event.GetExternalDataSourceCreated();
        auto& description = *tx.MutableCreateExternalDataSource();
        description.SetName(TString(ExtractBase(dstPath)));
        description.SetLocation(change.GetLocation());
        description.SetSourceType("ObjectStorage");
        description.MutableAuth()->MutableNone();
        return tx;
    }
};

class TExternalDataSourceAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateExternalDataSource, dstPath);
        tx.SetReplaceIfExists(true);
        const auto& change = event.GetExternalDataSourceAltered();
        auto& description = *tx.MutableCreateExternalDataSource();
        description.SetName(TString(ExtractBase(dstPath)));
        description.SetLocation(change.GetLocation());
        description.SetSourceType("ObjectStorage");
        description.MutableAuth()->MutableNone();
        return tx;
    }
};

class TExternalDataSourceDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropExternalDataSource, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TExternalTableCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateExternalTable, dstPath);
        const auto& change = event.GetExternalTableCreated();
        auto& description = *tx.MutableCreateExternalTable();
        description.SetName(TString(ExtractBase(dstPath)));
        description.SetLocation(change.GetLocation());
        description.SetSourceType("General");
        description.SetDataSourcePath(tx.GetWorkingDir() + "/" + TString(ExtractBase(change.GetDataSource())));
        for (const auto& item : change.GetColumns()) {
            auto& column = *description.AddColumns();
            column.SetId(item.GetId());
            column.SetName(item.GetName());
            column.SetType(item.GetType());
            column.SetNotNull(item.GetNotNull());
        }
        return tx;
    }
};

class TExternalTableAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateExternalTable, dstPath);
        tx.SetReplaceIfExists(true);
        const auto& change = event.GetExternalTableAltered();
        auto& description = *tx.MutableCreateExternalTable();
        description.SetName(TString(ExtractBase(dstPath)));
        description.SetLocation(change.GetLocation());
        description.SetSourceType("General");
        description.SetDataSourcePath(tx.GetWorkingDir() + "/" + TString(ExtractBase(change.GetDataSource())));
        for (const auto& item : change.GetColumns()) {
            auto& column = *description.AddColumns();
            column.SetId(item.GetId());
            column.SetName(item.GetName());
            column.SetType(item.GetType());
            column.SetNotNull(item.GetNotNull());
        }
        return tx;
    }
};

class TExternalTableDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropExternalTable, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

void AddColumn(NKikimrSchemeOp::TTableDescription& table, const NKikimrSchemeObjectEvents::TColumn& item) {
    auto& column = *table.AddColumns();
    column.SetName(item.GetName());
    column.SetType(item.GetType());
    column.SetNotNull(item.GetNotNull());
    if (item.GetFamily()) {
        column.SetFamily(item.GetFamily());
    }
}

void ApplyTableSettings(NKikimrSchemeOp::TTableDescription& table, const NKikimrSchemeObjectEvents::TTableSettings& settings) {
    if (settings.HasTTLSettings()) {
        table.MutableTTLSettings()->CopyFrom(settings.GetTTLSettings());
    }
    if (settings.HasDetailedMetricsSettings()) {
        table.MutableDetailedMetricsSettings()->CopyFrom(settings.GetDetailedMetricsSettings());
    }
    if (settings.HasPartitioningPolicy()) {
        table.MutablePartitionConfig()->MutablePartitioningPolicy()->CopyFrom(settings.GetPartitioningPolicy());
    }
    if (settings.HasCompactionPolicy()) {
        table.MutablePartitionConfig()->MutableCompactionPolicy()->CopyFrom(settings.GetCompactionPolicy());
    }
    if (settings.HasEnableFilterByKey()) {
        table.MutablePartitionConfig()->SetEnableFilterByKey(settings.GetEnableFilterByKey());
    }
    if (settings.FollowerGroupsSize()) {
        table.MutablePartitionConfig()->MutableFollowerGroups()->CopyFrom(settings.GetFollowerGroups());
    } else if (settings.HasCrossDataCenterFollowerCount()) {
        table.MutablePartitionConfig()->SetCrossDataCenterFollowerCount(settings.GetCrossDataCenterFollowerCount());
    } else if (settings.HasFollowerCount()) {
        table.MutablePartitionConfig()->SetFollowerCount(settings.GetFollowerCount());
    }
    if (settings.ColumnFamiliesSize()) {
        table.MutablePartitionConfig()->MutableColumnFamilies()->CopyFrom(settings.GetColumnFamilies());
    }
}

class TColumnStoreCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        const auto& change = event.GetColumnStoreCreated();
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateColumnStore, dstPath);
        auto& store = *tx.MutableCreateColumnStore();
        store.SetName(TString(ExtractBase(dstPath)));
        store.SetColumnShardCount(change.GetColumnShardCount());
        *store.MutableStorageConfig() = change.GetStorageConfig();
        store.MutableSchemaPresets()->CopyFrom(change.GetSchemaPresets());
        return tx;
    }
};

class TColumnStoreAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterColumnStore, dstPath);
        auto& store = *tx.MutableAlterColumnStore();
        store.SetName(TString(ExtractBase(dstPath)));
        store.MutableAlterSchemaPresets()->CopyFrom(event.GetColumnStoreAltered().GetAlterSchemaPresets());
        return tx;
    }
};

class TColumnStoreDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropColumnStore, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TColumnTableCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        const auto& change = event.GetColumnTableCreated();
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateColumnTable, dstPath);
        auto& table = *tx.MutableCreateColumnTable();
        table.SetName(TString(ExtractBase(dstPath)));
        table.SetColumnShardCount(change.GetColumnShardCount());
        if (change.HasSchema()) {
            auto& schema = *table.MutableSchema();
            schema = change.GetSchema();
            ui32 nextId = schema.ColumnsSize() + 1;
            for (auto& index : *schema.MutableIndexes()) {
                index.SetId(nextId++);
            }
        } else {
            table.SetSchemaPresetName(change.GetSchemaPresetName());
        }
        if (change.HasStorageConfig()) {
            *table.MutableStorageConfig() = change.GetStorageConfig();
        }
        if (change.HasSharding()) {
            *table.MutableSharding() = change.GetSharding();
        }
        if (change.HasTtlSettings()) {
            *table.MutableTtlSettings() = change.GetTtlSettings();
        }
        table.MutableMultiColumnStatistics()->CopyFrom(change.GetStatistics());
        return tx;
    }
};

class TColumnTableAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        const auto& change = event.GetColumnTableAltered();
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterColumnTable, dstPath);
        auto& table = *tx.MutableAlterColumnTable();
        table.SetName(TString(ExtractBase(dstPath)));
        if (change.HasAlterSchema()) {
            *table.MutableAlterSchema() = change.GetAlterSchema();
        }
        if (change.HasAlterTtlSettings()) {
            *table.MutableAlterTtlSettings() = change.GetAlterTtlSettings();
        }
        table.MutableUpsertMultiColumnStatistics()->CopyFrom(change.GetUpsertStatistics());
        table.MutableDropMultiColumnStatistics()->CopyFrom(change.GetDropStatistics());
        return tx;
    }
};

class TColumnTableDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropColumnTable, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TTableCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateTable, dstPath);
        auto& table = *tx.MutableCreateTable();
        table.SetName(TString(ExtractBase(dstPath)));
        const auto& change = event.GetTableCreated();
        for (const auto& column : change.GetColumns()) {
            AddColumn(table, column);
        }
        table.MutableKeyColumnNames()->CopyFrom(change.GetKeys());
        ApplyTableSettings(table, change.GetSettings());
        return tx;
    }
};

class TTableAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterTable, dstPath);
        auto& table = *tx.MutableAlterTable();
        table.SetName(TString(ExtractBase(dstPath)));
        const auto& change = event.GetTableAltered();
        for (const auto& column : change.GetAdded()) {
            AddColumn(table, column);
        }
        for (const auto& name : change.GetDropped()) {
            table.AddDropColumns()->SetName(name);
        }
        for (const auto& [name, family] : change.GetChangedFamilies()) {
            auto& moved = *table.AddColumns();
            moved.SetName(name);
            moved.SetFamily(family);
        }
        ApplyTableSettings(table, change.GetSettings());
        return tx;
    }
};

class TTableTruncatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription& dst) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpTruncateTable, dstPath);
        tx.SetInternal(true);
        tx.MutableTruncateTable()->SetTableName(TString(ExtractBase(dstPath)));
        auto& guard = *tx.AddApplyIf();
        guard.SetPathOwnerId(dst.GetSelf().GetSchemeshardId());
        guard.SetPathId(dst.GetSelf().GetPathId());
        guard.SetCheckEntityVersion(true);
        guard.SetPathVersion(dst.GetTable().GetTableSchemaVersion());
        return tx;
    }
};

class TTableDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropTable, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TStatisticsCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterTable, dstPath);
        auto& table = *tx.MutableAlterTable();
        table.SetName(TString(ExtractBase(dstPath)));
        auto& statistics = *table.AddMultiColumnStatistics();
        statistics.CopyFrom(event.GetStatisticsCreated().GetStatistics());
        statistics.ClearColumnIds();
        return tx;
    }
};

class TStatisticsDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterTable, dstPath);
        auto& table = *tx.MutableAlterTable();
        table.SetName(TString(ExtractBase(dstPath)));
        table.AddDropMultiColumnStatistics(event.GetStatisticsDropped().GetName());
        return tx;
    }
};

class TChangefeedCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateCdcStream, dstPath);
        auto& create = *tx.MutableCreateCdcStream();
        create.SetTableName(TString(ExtractBase(dstPath)));
        const auto& change = event.GetChangefeedCreated();
        auto& stream = *create.MutableStreamDescription();
        stream.SetName(change.GetName());
        stream.SetState(change.GetInitialScan()
            ? NKikimrSchemeOp::ECdcStreamStateScan
            : NKikimrSchemeOp::ECdcStreamStateReady);
        stream.SetMode(change.GetMode());
        stream.SetFormat(change.GetFormat());
        stream.SetVirtualTimestamps(change.GetVirtualTimestamps());
        stream.SetResolvedTimestampsIntervalMs(change.GetResolvedTimestampsIntervalMs());
        stream.SetSchemaChanges(change.GetSchemaChanges());
        stream.SetUserSIDs(change.GetUserSIDs());
        stream.SetTraceIds(change.GetTraceIds());
        return tx;
    }
};

class TChangefeedAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterCdcStream, dstPath);
        auto& alter = *tx.MutableAlterCdcStream();
        alter.SetTableName(TString(ExtractBase(dstPath)));
        alter.SetStreamName(event.GetChangefeedAltered().GetName());
        alter.MutableDisable();
        return tx;
    }
};

class TChangefeedDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropCdcStream, dstPath);
        auto& drop = *tx.MutableDropCdcStream();
        drop.SetTableName(TString(ExtractBase(dstPath)));
        drop.AddStreamName(event.GetChangefeedDropped().GetName());
        return tx;
    }
};

void ApplyTopicSettings(NKikimrSchemeOp::TPersQueueGroupDescription& topic, const NKikimrSchemeObjectEvents::TTopicSettings& settings) {
    topic.SetTotalGroupCount(settings.GetPartitions());
    topic.SetPartitionPerTablet(settings.GetPartitionsPerTablet());
    auto& config = *topic.MutablePQTabletConfig();
    if (settings.HasStrategy()) {
        config.MutablePartitionStrategy()->CopyFrom(settings.GetStrategy());
    }
    if (settings.HasCodecs()) {
        config.MutableCodecs()->CopyFrom(settings.GetCodecs());
    }
    config.MutableConsumers()->CopyFrom(settings.GetConsumers());
    if (settings.HasRequireAuthRead()) {
        config.SetRequireAuthRead(settings.GetRequireAuthRead());
    }
    if (settings.HasRequireAuthWrite()) {
        config.SetRequireAuthWrite(settings.GetRequireAuthWrite());
    }
    if (settings.HasFormatVersion()) {
        config.SetFormatVersion(settings.GetFormatVersion());
    }
    if (settings.HasMeteringMode()) {
        config.SetMeteringMode(settings.GetMeteringMode());
    }
    if (settings.HasContentBasedDeduplication()) {
        config.SetContentBasedDeduplication(settings.GetContentBasedDeduplication());
    }
    if (settings.HasMetricsLevel()) {
        config.SetMetricsLevel(settings.GetMetricsLevel());
    }
    if (settings.HasLocalDC()) {
        config.SetLocalDC(settings.GetLocalDC());
    }
    auto& partition = *config.MutablePartitionConfig();
    if (settings.HasMaxCountInPartition()) {
        partition.SetMaxCountInPartition(settings.GetMaxCountInPartition());
    }
    if (settings.HasMaxSizeInPartition()) {
        partition.SetMaxSizeInPartition(settings.GetMaxSizeInPartition());
    }
    if (settings.HasLifetimeSeconds()) {
        partition.SetLifetimeSeconds(settings.GetLifetimeSeconds());
    }
    if (settings.HasStorageLimitBytes()) {
        partition.SetStorageLimitBytes(settings.GetStorageLimitBytes());
    }
    if (settings.HasSourceIdLifetimeSeconds()) {
        partition.SetSourceIdLifetimeSeconds(settings.GetSourceIdLifetimeSeconds());
    }
    if (settings.HasSourceIdMaxCounts()) {
        partition.SetSourceIdMaxCounts(settings.GetSourceIdMaxCounts());
    }
    if (settings.HasWriteSpeedInBytesPerSecond()) {
        partition.SetWriteSpeedInBytesPerSecond(settings.GetWriteSpeedInBytesPerSecond());
    }
    if (settings.HasBurstSize()) {
        partition.SetBurstSize(settings.GetBurstSize());
    }
    if (settings.HasWriteSpeedInMessagesPerSecond()) {
        partition.SetWriteSpeedInMessagesPerSecond(settings.GetWriteSpeedInMessagesPerSecond());
    }
    if (settings.HasBurstSizeInMessages()) {
        partition.SetBurstSizeInMessages(settings.GetBurstSizeInMessages());
    }
}

class TTopicCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreatePersQueueGroup, dstPath);
        auto& topic = *tx.MutableCreatePersQueueGroup();
        topic.SetName(TString(ExtractBase(dstPath)));
        ApplyTopicSettings(topic, event.GetTopicCreated().GetSettings());
        return tx;
    }
};

class TTopicAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription& dst) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup, dstPath);
        auto& topic = *tx.MutableAlterPersQueueGroup();
        topic.SetName(TString(ExtractBase(dstPath)));
        const auto& current = dst.GetPersQueueGroup();
        const auto& local = current.GetPQTabletConfig();
        if (local.GetReplicationSourceConsumer()) {
            topic.MutablePQTabletConfig()->CopyFrom(local);
            topic.MutablePQTabletConfig()->ClearPartitionKeySchema();
        }
        ApplyTopicSettings(topic, event.GetTopicAltered().GetSettings());
        if (local.GetReplicationSourceConsumer()) {
            if (topic.GetTotalGroupCount() <= current.GetTotalGroupCount()) {
                topic.ClearTotalGroupCount();
            }
            auto& config = *topic.MutablePQTabletConfig();
            config.MutablePartitionStrategy()->CopyFrom(local.GetPartitionStrategy());
            if (!event.GetTopicAltered().GetSettings().HasStorageLimitBytes()) {
                config.MutablePartitionConfig()->ClearStorageLimitBytes();
            }
            PreserveMirrorConsumers(config, local);
        }
        return tx;
    }

private:
    static void PreserveMirrorConsumers(NKikimrPQ::TPQTabletConfig& config, const NKikimrPQ::TPQTabletConfig& local) {
        using TConfig = NKikimrPQ::TPQTabletConfig;
        THashMap<TString, const TConfig::TConsumer*> consumers;
        for (const auto& consumer : local.GetConsumers()) {
            consumers.emplace(consumer.GetName(), &consumer);
        }

        auto incoming = std::move(*config.MutableConsumers());
        config.ClearConsumers();
        for (auto& consumer : incoming) {
            const auto* previous = consumers.Value(consumer.GetName(), nullptr);
            if (consumer.GetType() != TConfig::CONSUMER_TYPE_STREAMING
                || consumer.GetName() == local.GetReplicationSourceConsumer()
                || (previous && previous->GetType() != TConfig::CONSUMER_TYPE_STREAMING))
            {
                continue;
            }
            if (previous) {
                consumer.SetVersion(previous->GetVersion());
                consumer.SetGeneration(previous->GetGeneration());
                consumer.SetReplicateOffsets(previous->GetReplicateOffsets());
            }
            *config.AddConsumers() = std::move(consumer);
        }
        for (const auto& consumer : local.GetConsumers()) {
            if (consumer.GetType() != TConfig::CONSUMER_TYPE_STREAMING) {
                *config.AddConsumers() = consumer;
            }
        }
    }
};

class TTopicDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropPersQueueGroup, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TSecretCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateSecret, dstPath);
        tx.SetFailOnExist(true);
        tx.MutableCreateSecret()->SetName(TString(ExtractBase(dstPath)));
        tx.MutableCreateSecret()->SetInheritPermissions(false);
        return tx;
    }
};

class TSecretAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterSecret, dstPath);
        tx.MutableAlterSecret()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TSecretDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropSecret, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TStreamingQueryCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateStreamingQuery, dstPath);
        auto& query = *tx.MutableCreateStreamingQuery();
        query.SetName(TString(ExtractBase(dstPath)));
        auto& properties = *query.MutableProperties()->MutableProperties();
        properties["run"] = "false";
        properties["query_text"] = event.GetStreamingQueryCreated().GetQueryText();
        return tx;
    }
};

class TStreamingQueryAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterStreamingQuery, dstPath);
        auto& query = *tx.MutableCreateStreamingQuery();
        query.SetName(TString(ExtractBase(dstPath)));
        auto& properties = *query.MutableProperties()->MutableProperties();
        properties["run"] = "false";
        properties["query_text"] = event.GetStreamingQueryAltered().GetQueryText();
        return tx;
    }
};

class TStreamingQueryDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropStreamingQuery, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TGroupRenamedHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterLogin);
        tx.SetWorkingDir(dstPath);
        auto& rename = *tx.MutableAlterLogin()->MutableRenameGroup();
        rename.SetGroup(event.GetGroupRenamed().GetGroup());
        rename.SetNewName(event.GetGroupRenamed().GetNewName());
        return tx;
    }
};

class TIndexCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        const auto& definition = event.GetIndexCreated().GetDefinition();
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterTable, dstPath);
        auto& table = *tx.MutableAlterTable();
        table.SetName(TString(ExtractBase(dstPath)));
        auto& index = *table.AddTableIndexes();
        index.SetName(definition.GetName());
        index.SetType(NKikimrSchemeOp::EIndexTypeLocalBloomFilter);
        index.SetState(NKikimrSchemeOp::EIndexStateReady);
        *index.MutableKeyColumnNames() = definition.GetKeyColumnNames();
        *index.MutableBloomFilterDescription() = definition.GetBloomFilterDescription();
        auto& prefix = *table.MutablePartitionConfig()->AddByKeyFilterPrefixes();
        prefix.SetPrefixLength(definition.KeyColumnNamesSize());
        prefix.SetFalsePositiveProbability(definition.GetBloomFilterDescription().GetFalsePositiveProbability());
        return tx;
    }
};

class TIndexDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropIndex, dstPath);
        auto& drop = *tx.MutableDropIndex();
        drop.SetTableName(TString(ExtractBase(dstPath)));
        drop.SetIndexName(event.GetIndexDropped().GetName());
        return tx;
    }
};

class TIndexRenamedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpMoveIndex, dstPath);
        auto& move = *tx.MutableMoveIndex();
        move.SetTablePath(dstPath);
        move.SetSrcPath(event.GetIndexRenamed().GetName());
        move.SetDstPath(event.GetIndexRenamed().GetNewName());
        move.SetAllowOverwrite(false);
        return tx;
    }
};

class TIndexAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        const auto& change = event.GetIndexAltered();
        NKikimrSchemeOp::TModifyScheme tx;
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        tx.SetWorkingDir(dstPath + "/" + change.GetName());
        auto& table = *tx.MutableAlterTable();
        table.SetName(TString(NTableIndex::ImplTable));
        auto& config = *table.MutablePartitionConfig();
        if (change.HasPartitioningPolicy()) {
            config.MutablePartitioningPolicy()->CopyFrom(change.GetPartitioningPolicy());
        }
        if (change.FollowerGroupsSize()) {
            config.MutableFollowerGroups()->CopyFrom(change.GetFollowerGroups());
        } else if (change.HasCrossDataCenterFollowerCount()) {
            config.SetCrossDataCenterFollowerCount(change.GetCrossDataCenterFollowerCount());
        } else if (change.HasFollowerCount()) {
            config.SetFollowerCount(change.GetFollowerCount());
        }
        return tx;
    }
};

class TDatabaseLifecycleHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        if (event.HasDatabaseDropped()) {
            Ydb::Cms::RemoveDatabaseRequest request;
            request.set_path(dstPath);
            return request;
        }
        Ydb::Cms::CreateDatabaseRequest request;
        request.set_path(dstPath);
        const auto& change = event.GetDatabaseCreated();
        if (change.HasSharedDatabase()) {
            request.mutable_serverless_resources()->set_shared_database_path(change.GetSharedDatabase());
        } else if (change.GetShared()) {
            request.mutable_shared_resources()->CopyFrom(change.GetResources());
        } else {
            request.mutable_resources()->CopyFrom(change.GetResources());
        }
        request.mutable_options()->CopyFrom(change.GetOptions());
        if (change.HasSchemaOperationQuotas()) {
            request.mutable_schema_operation_quotas()->CopyFrom(change.GetSchemaOperationQuotas());
        }
        if (change.HasDatabaseQuotas()) {
            request.mutable_database_quotas()->CopyFrom(change.GetDatabaseQuotas());
        }
        if (change.HasScaleRecommenderPolicies()) {
            request.mutable_scale_recommender_policies()->CopyFrom(change.GetScaleRecommenderPolicies());
        }
        for (const auto& attribute : change.GetAttributes()) {
            if (!attribute.GetKey().StartsWith("__")) {
                (*request.mutable_attributes())[attribute.GetKey()] = attribute.GetValue();
            }
        }
        return request;
    }
};

class TDatabaseAlteredHandler: public TDatabaseEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription& dst) const override
    {
        const bool plain = dst.GetSelf().GetPathType() == NKikimrSchemeOp::EPathTypeSubDomain
            && dst.GetSelf().GetSchemeshardId() == dst.GetDomainDescription().GetDomainKey().GetSchemeShard();
        auto tx = MakeOperation(plain ? NKikimrSchemeOp::ESchemeOpAlterSubDomain : NKikimrSchemeOp::ESchemeOpAlterExtSubDomain, dstPath);
        auto& domain = *tx.MutableSubDomain();
        domain.SetName(TString(ExtractBase(dstPath)));
        const auto& change = event.GetDatabaseSettingsChanged();
        if (change.HasTablesMetricsLevel() && (!change.HasMaxPaths() || !dst.HasDomainDescription()
            || change.GetTablesMetricsLevel() != dst.GetDomainDescription().GetTablesMetricsLevel()))
        {
            domain.SetTablesMetricsLevel(change.GetTablesMetricsLevel());
        }
        if (change.HasMaxPaths()) {
            domain.MutableSchemeLimits()->SetMaxPaths(change.GetMaxPaths());
        }
        if (change.HasMaxShards()) {
            domain.MutableSchemeLimits()->SetMaxShards(change.GetMaxShards());
        }
        if (change.HasMaxShardsInPath()) {
            domain.MutableSchemeLimits()->SetMaxShardsInPath(change.GetMaxShardsInPath());
        }
        if (change.HasMaxChildrenInDir()) {
            domain.MutableSchemeLimits()->SetMaxChildrenInDir(change.GetMaxChildrenInDir());
        }
        return tx;
    }
};

class TTransferCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateTransfer, dstPath);
        const auto& change = event.GetTransferCreated();
        auto& replication = *tx.MutableReplication();
        replication.SetName(TString(ExtractBase(dstPath)));
        auto& config = *replication.MutableConfig();
        auto& connection = *config.MutableSrcConnectionParams();
        connection.SetEndpoint(change.GetEndpoint());
        connection.SetDatabase(change.GetDatabase());
        config.MutableConsistencySettings()->MutableRow();
        auto& specific = *config.MutableTransferSpecific();
        specific.MutableBatching()->SetBatchSizeBytes(change.GetBatchSizeBytes());
        specific.MutableBatching()->SetFlushIntervalMilliSeconds(change.GetFlushIntervalMilliSeconds());
        auto& target = *specific.MutableTarget();
        target.SetTransformLambda(change.GetTransformLambda());
        target.SetSrcPath(change.GetSource());
        target.SetDstPath(TString(ExtractParent(dstPath)) + "/" + change.GetDestination());
        return tx;
    }
};

class TTransferAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterTransfer, dstPath);
        auto& alter = *tx.MutableAlterReplication();
        alter.SetName(TString(ExtractBase(dstPath)));
        if (event.GetTransferAltered().GetPaused()) {
            alter.MutableState()->MutablePaused();
        } else {
            alter.MutableState()->MutableStandBy();
        }
        return tx;
    }
};

class TTransferDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropTransfer, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TAsyncReplicationCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpCreateReplication, dstPath);
        const auto& change = event.GetAsyncReplicationCreated();
        auto& replication = *tx.MutableReplication();
        replication.SetName(TString(ExtractBase(dstPath)));
        auto& config = *replication.MutableConfig();
        auto& connection = *config.MutableSrcConnectionParams();
        connection.SetEndpoint(change.GetEndpoint());
        connection.SetDatabase(change.GetDatabase());
        config.MutableConsistencySettings()->MutableRow();
        config.SetInitialScan(true);
        config.SetNestedTableOnly(true);
        auto& target = *config.MutableSpecific()->AddTargets();
        target.SetSrcPath(change.GetSource());
        target.SetDstPath(TString(ExtractParent(dstPath)) + "/" + change.GetDestination());
        return tx;
    }
};

class TAsyncReplicationAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterReplication, dstPath);
        auto& alter = *tx.MutableAlterReplication();
        alter.SetName(TString(ExtractBase(dstPath)));
        if (event.GetAsyncReplicationAltered().GetPaused()) {
            alter.MutableState()->MutablePaused();
        } else {
            alter.MutableState()->MutableStandBy();
        }
        return tx;
    }
};

class TAsyncReplicationDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpDropReplication, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TRateLimiterResourceCreatedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString&, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrKesus::TEvAddQuoterResource tx;
        tx.SetEventProducerId(event.GetProducerId());
        tx.SetEventSeqNo(event.GetSeqNo());
        const auto& change = event.GetRateLimiterResourceCreated();
        auto& resource = *tx.MutableResource();
        resource.SetResourcePath(change.GetName());
        resource.MutableHierarchicalDRRResourceConfig()->CopyFrom(change.GetSettings());
        return tx;
    }
};

class TRateLimiterResourceAlteredHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString&, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrKesus::TEvUpdateQuoterResource tx;
        tx.SetPreserveAccountingConfig(true);
        const auto& change = event.GetRateLimiterResourceAltered();
        auto& resource = *tx.MutableResource();
        resource.SetResourcePath(change.GetName());
        resource.MutableHierarchicalDRRResourceConfig()->CopyFrom(change.GetSettings());
        return tx;
    }
};

class TRateLimiterResourceDroppedHandler: public ISchemeObjectEventHandler {
public:
    TObjectOperation BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString&, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NKikimrKesus::TEvDeleteQuoterResource tx;
        const auto& change = event.GetRateLimiterResourceDropped();
        tx.SetResourcePath(change.GetName());
        return tx;
    }
};

} // anonymous namespace

TString MapDatabaseResources(const NKikimrReplication::TReplicationDefaults& config, const TString& endpoint,
        const NKikimrSchemeObjectEvents::TEvent& event, const TString& dstPath, TObjectOperation& operation)
{
    const auto& entity = event.GetEntity().GetPath();
    const auto& source = entity.GetPath();
    const auto validPath = [](const TString& path) {
        if (path.empty() || !path.StartsWith('/') || path != CanonizePath(path)) {
            return false;
        }
        for (const auto& part : SplitPath(path)) {
            if (part == "." || part == ".." || NNaming::IsInternalName(part)) {
                return false;
            }
        }
        return !ExtractBase(path).empty();
    };
    if (event.GetProducerId() != MakeConsoleID() || !entity.GetPathId().GetOwnerId() || !entity.GetPathId().GetLocalId()
        || (entity.GetPathType() != NKikimrSchemeOp::EPathTypeExtSubDomain && entity.GetPathType() != NKikimrSchemeOp::EPathTypeSubDomain)
        || endpoint.empty() || !validPath(source) || !validPath(dstPath) || ExtractBase(source) != ExtractBase(dstPath))
    {
        return "Invalid database event identity or path";
    }

    using TMapping = NKikimrReplication::TReplicationDefaults::TDatabaseMapping;
    TVector<const TMapping*> mappings;
    bool allowShared = true;
    for (const auto& mapping : config.GetDatabaseMappings()) {
        if (mapping.GetSourceEndpoint() == endpoint && mapping.GetSourceDirectory() == ExtractParent(source)
            && mapping.GetDestinationDirectory() == ExtractParent(dstPath))
        {
            mappings.push_back(&mapping);
            allowShared &= mapping.GetAllowSharedResources();
        }
    }
    if (mappings.empty()) {
        return "Database replication requires an explicit endpoint and directory mapping";
    }
    if (event.HasDatabaseDropped()) {
        return {};
    }

    auto& request = std::get<Ydb::Cms::CreateDatabaseRequest>(operation);
    if ((request.has_shared_resources() || request.has_serverless_resources()) && !allowShared) {
        return "Shared database resources are disabled for this mapping";
    }
    const auto findStorageMapping = [&](const TString& kind) -> const TMapping* {
        const TMapping* match = nullptr;
        for (const auto* mapping : mappings) {
            if (mapping->GetSourceStorageKind() == kind) {
                if (match || kind.empty() || !mapping->GetDestinationStorageKind()) {
                    return nullptr;
                }
                match = mapping;
            }
        }
        return match;
    };
    if (request.has_database_quotas()) {
        for (auto& quota : *request.mutable_database_quotas()->mutable_storage_quotas()) {
            const auto* match = findStorageMapping(quota.unit_kind());
            if (!match) {
                return "Database quota requires a unique storage mapping";
            }
            quota.set_unit_kind(match->GetDestinationStorageKind());
        }
    }
    if (request.has_serverless_resources()) {
        const auto& shared = event.GetDatabaseCreated().GetSharedDatabase();
        const auto& sharedId = event.GetDatabaseCreated().GetSharedDatabaseId();
        if (!validPath(shared) || ExtractParent(shared) != ExtractParent(source) || shared == source
            || !sharedId.GetOwnerId() || !sharedId.GetLocalId())
        {
            return "Shared database must belong to the same source directory and have a generation";
        }
        request.mutable_serverless_resources()->set_shared_database_path(
            TString(ExtractParent(dstPath)) + "/" + TString(ExtractBase(shared)));
        return {};
    }

    auto& resources = request.has_shared_resources() ? *request.mutable_shared_resources() : *request.mutable_resources();
    THashSet<TString> storage;
    THashSet<std::pair<TString, TString>> compute;
    for (auto& unit : *resources.mutable_storage_units()) {
        const auto* match = findStorageMapping(unit.unit_kind());
        if (!match || !unit.count() || unit.count() > match->GetMaxStorageUnits()
            || !storage.emplace(match->GetDestinationStorageKind()).second)
        {
            return "Unmapped, duplicate or excessive database storage allocation";
        }
        unit.set_unit_kind(match->GetDestinationStorageKind());
    }
    for (auto& unit : *resources.mutable_computational_units()) {
        const TMapping* match = nullptr;
        for (const auto* mapping : mappings) {
            if (mapping->GetSourceComputeKind() == unit.unit_kind() && mapping->GetSourceZone() == unit.availability_zone()) {
                if (match) {
                    return "Ambiguous database compute mapping";
                }
                match = mapping;
            }
        }
        if (!match || unit.unit_kind().empty() || !unit.count() || unit.count() > match->GetMaxComputeUnits()
            || !match->GetDestinationComputeKind() || !compute.emplace(match->GetDestinationComputeKind(), match->GetDestinationZone()).second)
        {
            return "Unmapped, duplicate or excessive database compute allocation";
        }
        unit.set_unit_kind(match->GetDestinationComputeKind());
        unit.set_availability_zone(match->GetDestinationZone());
    }
    return {};
}

const ISchemeObjectEventHandler* FindSchemeObjectEventHandler(NKikimrSchemeObjectEvents::TEvent::ChangeCase change) {
    static const TGrantsAlteredHandler grantsAltered;
    static const TOwnerAlteredHandler ownerAltered;
    static const TUserAttributesAlteredHandler userAttributesAltered;
    static const TDirectoryCreatedHandler directoryCreated;
    static const TDirectoryDroppedHandler directoryDropped;

    static const TUserCreatedHandler userCreated;
    static const TUserAlteredHandler userAltered;
    static const TUserDroppedHandler userDropped;
    static const TGroupCreatedHandler groupCreated;
    static const TGroupAlteredHandler groupAltered;
    static const TGroupDroppedHandler groupDropped;

    static const TViewCreatedHandler viewCreated;
    static const TViewDroppedHandler viewDropped;
    static const TSequenceCreatedHandler sequenceCreated;
    static const TSequenceAlteredHandler sequenceAltered;
    static const TSequenceDroppedHandler sequenceDropped;
    static const TBlockStoreVolumeCreatedHandler blockStoreVolumeCreated;
    static const TDropServiceObjectHandler blockStoreVolumeDropped(NKikimrSchemeOp::ESchemeOpDropBlockStoreVolume);
    static const TBlockStoreVolumeAlteredHandler blockStoreVolumeAltered;
    static const TBlockStoreVolumeAssignedHandler blockStoreVolumeAssigned;
    static const TFileStoreCreatedHandler fileStoreCreated;
    static const TDropServiceObjectHandler fileStoreDropped(NKikimrSchemeOp::ESchemeOpDropFileStore);
    static const TFileStoreAlteredHandler fileStoreAltered;
    static const TSolomonVolumeCreatedHandler solomonVolumeCreated;
    static const TDropServiceObjectHandler solomonVolumeDropped(NKikimrSchemeOp::ESchemeOpDropSolomonVolume);
    static const TSolomonVolumeAlteredHandler solomonVolumeAltered;
    static const TBlobDepotCreatedHandler blobDepotCreated;
    static const TRtmrVolumeCreatedHandler rtmrVolumeCreated;
    static const TTestShardSetCreatedHandler testShardSetCreated;
    static const TDropServiceObjectHandler testShardSetDropped(NKikimrSchemeOp::ESchemeOpDropTestShardSet);
    static const TCoordinationNodeCreatedHandler coordinationNodeCreated;
    static const TCoordinationNodeAlteredHandler coordinationNodeAltered;
    static const TCoordinationNodeDroppedHandler coordinationNodeDropped;

    static const TResourcePoolCreatedHandler resourcePoolCreated;
    static const TResourcePoolAlteredHandler resourcePoolAltered;
    static const TResourcePoolDroppedHandler resourcePoolDropped;
    static const TClassifierHandler classifier;
    static const TSysViewCreatedHandler sysViewCreated;
    static const TSysViewDroppedHandler sysViewDropped;
    static const TBackupCollectionCreatedHandler backupCollectionCreated;
    static const TBackupCollectionDroppedHandler backupCollectionDropped;

    static const TExternalDataSourceCreatedHandler externalDataSourceCreated;
    static const TExternalDataSourceAlteredHandler externalDataSourceAltered;
    static const TExternalDataSourceDroppedHandler externalDataSourceDropped;
    static const TExternalTableCreatedHandler externalTableCreated;
    static const TExternalTableAlteredHandler externalTableAltered;
    static const TExternalTableDroppedHandler externalTableDropped;

    static const TColumnStoreCreatedHandler columnStoreCreated;
    static const TColumnStoreAlteredHandler columnStoreAltered;
    static const TColumnStoreDroppedHandler columnStoreDropped;
    static const TColumnTableCreatedHandler columnTableCreated;
    static const TColumnTableAlteredHandler columnTableAltered;
    static const TColumnTableDroppedHandler columnTableDropped;
    static const TTableCreatedHandler tableCreated;
    static const TTableAlteredHandler tableAltered;
    static const TTableTruncatedHandler tableTruncated;
    static const TTableDroppedHandler tableDropped;
    static const TStatisticsCreatedHandler statisticsCreated;
    static const TStatisticsDroppedHandler statisticsDropped;

    static const TChangefeedCreatedHandler changefeedCreated;
    static const TChangefeedAlteredHandler changefeedAltered;
    static const TChangefeedDroppedHandler changefeedDropped;

    static const TTopicCreatedHandler topicCreated;
    static const TTopicAlteredHandler topicAltered;
    static const TTopicDroppedHandler topicDropped;

    static const TSecretCreatedHandler secretCreated;
    static const TSecretAlteredHandler secretAltered;
    static const TSecretDroppedHandler secretDropped;

    static const TStreamingQueryCreatedHandler streamingQueryCreated;
    static const TStreamingQueryAlteredHandler streamingQueryAltered;
    static const TStreamingQueryDroppedHandler streamingQueryDropped;

    static const TGroupRenamedHandler groupRenamed;

    static const TIndexCreatedHandler indexCreated;
    static const TIndexDroppedHandler indexDropped;
    static const TIndexRenamedHandler indexRenamed;
    static const TIndexAlteredHandler indexAltered;
    static const TDatabaseAlteredHandler databaseAltered;
    static const TDatabaseLifecycleHandler databaseLifecycle;

    static const TTransferCreatedHandler transferCreated;
    static const TTransferAlteredHandler transferAltered;
    static const TTransferDroppedHandler transferDropped;
    static const TAsyncReplicationCreatedHandler asyncReplicationCreated;
    static const TAsyncReplicationAlteredHandler asyncReplicationAltered;
    static const TAsyncReplicationDroppedHandler asyncReplicationDropped;

    static const TRateLimiterResourceCreatedHandler rateLimiterResourceCreated;
    static const TRateLimiterResourceAlteredHandler rateLimiterResourceAltered;
    static const TRateLimiterResourceDroppedHandler rateLimiterResourceDropped;

    switch (change) {
    case NKikimrSchemeObjectEvents::TEvent::kGrantsAltered:
    case NKikimrSchemeObjectEvents::TEvent::kDatabaseGrantsAltered:
        return &grantsAltered;
    case NKikimrSchemeObjectEvents::TEvent::kOwnerAltered:
    case NKikimrSchemeObjectEvents::TEvent::kDatabaseOwnerAltered:
        return &ownerAltered;
    case NKikimrSchemeObjectEvents::TEvent::kUserAttributesAltered:
    case NKikimrSchemeObjectEvents::TEvent::kDatabaseUserAttributesAltered:
        return &userAttributesAltered;
    case NKikimrSchemeObjectEvents::TEvent::kDirectoryCreated:
        return &directoryCreated;
    case NKikimrSchemeObjectEvents::TEvent::kDirectoryDropped:
        return &directoryDropped;
    case NKikimrSchemeObjectEvents::TEvent::kUserCreated:
        return &userCreated;
    case NKikimrSchemeObjectEvents::TEvent::kUserAltered:
        return &userAltered;
    case NKikimrSchemeObjectEvents::TEvent::kUserDropped:
        return &userDropped;
    case NKikimrSchemeObjectEvents::TEvent::kGroupCreated:
        return &groupCreated;
    case NKikimrSchemeObjectEvents::TEvent::kGroupAltered:
        return &groupAltered;
    case NKikimrSchemeObjectEvents::TEvent::kGroupDropped:
        return &groupDropped;
    case NKikimrSchemeObjectEvents::TEvent::kViewCreated:
        return &viewCreated;
    case NKikimrSchemeObjectEvents::TEvent::kViewDropped:
        return &viewDropped;
    case NKikimrSchemeObjectEvents::TEvent::kSequenceCreated:
        return &sequenceCreated;
    case NKikimrSchemeObjectEvents::TEvent::kSequenceAltered:
        return &sequenceAltered;
    case NKikimrSchemeObjectEvents::TEvent::kSequenceDropped:
        return &sequenceDropped;
    case NKikimrSchemeObjectEvents::TEvent::kBlockStoreVolumeCreated:
        return &blockStoreVolumeCreated;
    case NKikimrSchemeObjectEvents::TEvent::kBlockStoreVolumeDropped:
        return &blockStoreVolumeDropped;
    case NKikimrSchemeObjectEvents::TEvent::kBlockStoreVolumeAltered:
        return &blockStoreVolumeAltered;
    case NKikimrSchemeObjectEvents::TEvent::kBlockStoreVolumeAssigned:
        return &blockStoreVolumeAssigned;
    case NKikimrSchemeObjectEvents::TEvent::kFileStoreCreated:
        return &fileStoreCreated;
    case NKikimrSchemeObjectEvents::TEvent::kFileStoreDropped:
        return &fileStoreDropped;
    case NKikimrSchemeObjectEvents::TEvent::kFileStoreAltered:
        return &fileStoreAltered;
    case NKikimrSchemeObjectEvents::TEvent::kSolomonVolumeCreated:
        return &solomonVolumeCreated;
    case NKikimrSchemeObjectEvents::TEvent::kSolomonVolumeDropped:
        return &solomonVolumeDropped;
    case NKikimrSchemeObjectEvents::TEvent::kSolomonVolumeAltered:
        return &solomonVolumeAltered;
    case NKikimrSchemeObjectEvents::TEvent::kBlobDepotCreated:
        return &blobDepotCreated;
    case NKikimrSchemeObjectEvents::TEvent::kRtmrVolumeCreated:
        return &rtmrVolumeCreated;
    case NKikimrSchemeObjectEvents::TEvent::kTestShardSetCreated:
        return &testShardSetCreated;
    case NKikimrSchemeObjectEvents::TEvent::kTestShardSetDropped:
        return &testShardSetDropped;
    case NKikimrSchemeObjectEvents::TEvent::kCoordinationNodeCreated:
        return &coordinationNodeCreated;
    case NKikimrSchemeObjectEvents::TEvent::kCoordinationNodeAltered:
        return &coordinationNodeAltered;
    case NKikimrSchemeObjectEvents::TEvent::kCoordinationNodeDropped:
        return &coordinationNodeDropped;
    case NKikimrSchemeObjectEvents::TEvent::kResourcePoolCreated:
        return &resourcePoolCreated;
    case NKikimrSchemeObjectEvents::TEvent::kResourcePoolAltered:
        return &resourcePoolAltered;
    case NKikimrSchemeObjectEvents::TEvent::kResourcePoolDropped:
        return &resourcePoolDropped;
    case NKikimrSchemeObjectEvents::TEvent::kResourcePoolClassifierCreated:
    case NKikimrSchemeObjectEvents::TEvent::kResourcePoolClassifierAltered:
    case NKikimrSchemeObjectEvents::TEvent::kResourcePoolClassifierDropped:
        return &classifier;
    case NKikimrSchemeObjectEvents::TEvent::kSysViewCreated:
        return &sysViewCreated;
    case NKikimrSchemeObjectEvents::TEvent::kSysViewDropped:
        return &sysViewDropped;
    case NKikimrSchemeObjectEvents::TEvent::kBackupCollectionCreated:
        return &backupCollectionCreated;
    case NKikimrSchemeObjectEvents::TEvent::kBackupCollectionDropped:
        return &backupCollectionDropped;
    case NKikimrSchemeObjectEvents::TEvent::kExternalDataSourceCreated:
        return &externalDataSourceCreated;
    case NKikimrSchemeObjectEvents::TEvent::kExternalDataSourceAltered:
        return &externalDataSourceAltered;
    case NKikimrSchemeObjectEvents::TEvent::kExternalDataSourceDropped:
        return &externalDataSourceDropped;
    case NKikimrSchemeObjectEvents::TEvent::kExternalTableCreated:
        return &externalTableCreated;
    case NKikimrSchemeObjectEvents::TEvent::kExternalTableAltered:
        return &externalTableAltered;
    case NKikimrSchemeObjectEvents::TEvent::kExternalTableDropped:
        return &externalTableDropped;
    case NKikimrSchemeObjectEvents::TEvent::kColumnStoreCreated:
        return &columnStoreCreated;
    case NKikimrSchemeObjectEvents::TEvent::kColumnStoreAltered:
        return &columnStoreAltered;
    case NKikimrSchemeObjectEvents::TEvent::kColumnStoreDropped:
        return &columnStoreDropped;
    case NKikimrSchemeObjectEvents::TEvent::kColumnTableCreated:
        return &columnTableCreated;
    case NKikimrSchemeObjectEvents::TEvent::kColumnTableAltered:
        return &columnTableAltered;
    case NKikimrSchemeObjectEvents::TEvent::kColumnTableDropped:
        return &columnTableDropped;
    case NKikimrSchemeObjectEvents::TEvent::kTableCreated:
        return &tableCreated;
    case NKikimrSchemeObjectEvents::TEvent::kTableAltered:
        return &tableAltered;
    case NKikimrSchemeObjectEvents::TEvent::kTableTruncated:
        return &tableTruncated;
    case NKikimrSchemeObjectEvents::TEvent::kTableDropped:
        return &tableDropped;
    case NKikimrSchemeObjectEvents::TEvent::kStatisticsCreated:
        return &statisticsCreated;
    case NKikimrSchemeObjectEvents::TEvent::kStatisticsDropped:
        return &statisticsDropped;
    case NKikimrSchemeObjectEvents::TEvent::kChangefeedCreated:
        return &changefeedCreated;
    case NKikimrSchemeObjectEvents::TEvent::kChangefeedAltered:
        return &changefeedAltered;
    case NKikimrSchemeObjectEvents::TEvent::kChangefeedDropped:
        return &changefeedDropped;
    case NKikimrSchemeObjectEvents::TEvent::kTopicCreated:
        return &topicCreated;
    case NKikimrSchemeObjectEvents::TEvent::kTopicAltered:
        return &topicAltered;
    case NKikimrSchemeObjectEvents::TEvent::kTopicDropped:
        return &topicDropped;
    case NKikimrSchemeObjectEvents::TEvent::kSecretCreated:
        return &secretCreated;
    case NKikimrSchemeObjectEvents::TEvent::kSecretAltered:
        return &secretAltered;
    case NKikimrSchemeObjectEvents::TEvent::kSecretDropped:
        return &secretDropped;
    case NKikimrSchemeObjectEvents::TEvent::kStreamingQueryCreated:
        return &streamingQueryCreated;
    case NKikimrSchemeObjectEvents::TEvent::kStreamingQueryAltered:
        return &streamingQueryAltered;
    case NKikimrSchemeObjectEvents::TEvent::kStreamingQueryDropped:
        return &streamingQueryDropped;
    case NKikimrSchemeObjectEvents::TEvent::kGroupRenamed:
        return &groupRenamed;
    case NKikimrSchemeObjectEvents::TEvent::kIndexCreated:
        return &indexCreated;
    case NKikimrSchemeObjectEvents::TEvent::kIndexDropped:
        return &indexDropped;
    case NKikimrSchemeObjectEvents::TEvent::kIndexRenamed:
        return &indexRenamed;
    case NKikimrSchemeObjectEvents::TEvent::kIndexAltered:
        return &indexAltered;
    case NKikimrSchemeObjectEvents::TEvent::kDatabaseSettingsChanged:
        return &databaseAltered;
    case NKikimrSchemeObjectEvents::TEvent::kDatabaseCreated:
    case NKikimrSchemeObjectEvents::TEvent::kDatabaseDropped:
        return &databaseLifecycle;
    case NKikimrSchemeObjectEvents::TEvent::kTransferCreated:
        return &transferCreated;
    case NKikimrSchemeObjectEvents::TEvent::kTransferAltered:
        return &transferAltered;
    case NKikimrSchemeObjectEvents::TEvent::kTransferDropped:
        return &transferDropped;
    case NKikimrSchemeObjectEvents::TEvent::kAsyncReplicationCreated:
        return &asyncReplicationCreated;
    case NKikimrSchemeObjectEvents::TEvent::kAsyncReplicationAltered:
        return &asyncReplicationAltered;
    case NKikimrSchemeObjectEvents::TEvent::kAsyncReplicationDropped:
        return &asyncReplicationDropped;
    case NKikimrSchemeObjectEvents::TEvent::kRateLimiterResourceCreated:
        return &rateLimiterResourceCreated;
    case NKikimrSchemeObjectEvents::TEvent::kRateLimiterResourceAltered:
        return &rateLimiterResourceAltered;
    case NKikimrSchemeObjectEvents::TEvent::kRateLimiterResourceDropped:
        return &rateLimiterResourceDropped;
    default:
        return nullptr;
    }
}

}
