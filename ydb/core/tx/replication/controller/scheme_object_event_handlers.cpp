#include "scheme_object_event_handlers.h"

#include <ydb/core/base/path.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/library/aclib/aclib.h>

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
    NKikimrSchemeOp::TModifyScheme BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        NACLib::TDiffACL diff;
        diff.ClearAccess();
        for (const auto& ace : event.GetGrantsAltered().GetAcl().GetACE()) {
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
    NKikimrSchemeOp::TModifyScheme BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpModifyACL, dstPath);
        auto& modify = *tx.MutableModifyACL();
        modify.SetName(TString(ExtractBase(dstPath)));
        modify.SetNewOwner(event.GetOwnerAltered().GetOwner());
        return tx;
    }
};

class TUserAttributesAlteredHandler: public ISchemeObjectEventHandler {
    static constexpr TStringBuf SystemAttributePrefix = "__";

    static bool IsSystemAttribute(const TString& key) {
        return key.StartsWith(SystemAttributePrefix);
    }

public:
    NKikimrSchemeOp::TModifyScheme BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription& dst) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpAlterUserAttributes, dstPath);
        auto& alter = *tx.MutableAlterUserAttributes();
        alter.SetPathName(TString(ExtractBase(dstPath)));

        THashSet<TString> keys;
        for (const auto& attr : event.GetUserAttributesAltered().GetAttributes()) {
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
    NKikimrSchemeOp::TModifyScheme BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpMkDir, dstPath);
        tx.MutableMkDir()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TDirectoryDroppedHandler: public ISchemeObjectEventHandler {
public:
    NKikimrSchemeOp::TModifyScheme BuildOperation(const NKikimrSchemeObjectEvents::TEvent&,
        const TString& dstPath, const NKikimrSchemeOp::TPathDescription&) const override
    {
        auto tx = MakeOperation(NKikimrSchemeOp::ESchemeOpRmDir, dstPath);
        tx.MutableDrop()->SetName(TString(ExtractBase(dstPath)));
        return tx;
    }
};

class TUserCreatedHandler: public ISchemeObjectEventHandler {
public:
    NKikimrSchemeOp::TModifyScheme BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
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

class TUserAlteredHandler: public ISchemeObjectEventHandler {
public:
    NKikimrSchemeOp::TModifyScheme BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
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

class TUserDroppedHandler: public ISchemeObjectEventHandler {
public:
    NKikimrSchemeOp::TModifyScheme BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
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

class TGroupCreatedHandler: public ISchemeObjectEventHandler {
public:
    NKikimrSchemeOp::TModifyScheme BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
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

class TGroupAlteredHandler: public ISchemeObjectEventHandler {
public:
    NKikimrSchemeOp::TModifyScheme BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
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

class TGroupDroppedHandler: public ISchemeObjectEventHandler {
public:
    NKikimrSchemeOp::TModifyScheme BuildOperation(const NKikimrSchemeObjectEvents::TEvent& event,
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

} // anonymous namespace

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

    switch (change) {
    case NKikimrSchemeObjectEvents::TEvent::kGrantsAltered:
        return &grantsAltered;
    case NKikimrSchemeObjectEvents::TEvent::kOwnerAltered:
        return &ownerAltered;
    case NKikimrSchemeObjectEvents::TEvent::kUserAttributesAltered:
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
    default:
        return nullptr;
    }
}

}
