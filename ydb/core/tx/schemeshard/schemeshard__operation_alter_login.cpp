#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard__scheme_object_events.h"
#include "schemeshard_audit_log.h"
#include "schemeshard_impl.h"

#include <ydb/core/base/auth.h>
#include <ydb/core/base/local_user_token.h>
#include <ydb/core/protos/auth.pb.h>

#include <ydb/library/security/util.h>

#include <library/cpp/string_utils/base64/base64.h>
#include <openssl/rand.h>

#include <algorithm>
#include <array>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace {

using namespace NKikimr;
using namespace NSchemeShard;

void PublishLoginChange(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, ui64 version,
        const NKikimrSchemeOp::TAlterLogin& login)
{
    if (!context.SS->AreSchemeObjectEventsEnabledFor(path)) {
        return;
    }
    switch (login.GetAlterCase()) {
        case NKikimrSchemeOp::TAlterLogin::kCreateUser: {
            const auto& operation = login.GetCreateUser();
            NKikimrSchemeObjectEvents::TUserCreated change;
            change.SetUser(operation.GetUser());
            change.SetCanLogin(operation.GetCanLogin());
            PublishSchemeObjectEvent(context, db, path, version, std::move(change));
            return;
        }
        case NKikimrSchemeOp::TAlterLogin::kModifyUser: {
            const auto& operation = login.GetModifyUser();
            if (!operation.HasCanLogin()) {
                return;
            }
            NKikimrSchemeObjectEvents::TUserAltered change;
            change.SetUser(operation.GetUser());
            change.SetCanLogin(operation.GetCanLogin());
            PublishSchemeObjectEvent(context, db, path, version, std::move(change));
            return;
        }
        case NKikimrSchemeOp::TAlterLogin::kRemoveUser: {
            const auto& operation = login.GetRemoveUser();
            NKikimrSchemeObjectEvents::TUserDropped change;
            change.SetUser(operation.GetUser());
            PublishSchemeObjectEvent(context, db, path, version, std::move(change));
            return;
        }
        case NKikimrSchemeOp::TAlterLogin::kCreateGroup: {
            const auto& operation = login.GetCreateGroup();
            NKikimrSchemeObjectEvents::TGroupCreated change;
            change.SetGroup(operation.GetGroup());
            PublishSchemeObjectEvent(context, db, path, version, std::move(change));
            return;
        }
        case NKikimrSchemeOp::TAlterLogin::kRenameGroup: {
            const auto& operation = login.GetRenameGroup();
            NKikimrSchemeObjectEvents::TGroupRenamed change;
            change.SetGroup(operation.GetGroup());
            change.SetNewName(operation.GetNewName());
            PublishSchemeObjectEvent(context, db, path, version, std::move(change));
            return;
        }
        case NKikimrSchemeOp::TAlterLogin::kAddGroupMembership: {
            const auto& operation = login.GetAddGroupMembership();
            NKikimrSchemeObjectEvents::TGroupAltered change;
            change.SetGroup(operation.GetGroup());
            change.SetMember(operation.GetMember());
            change.SetAdd(true);
            PublishSchemeObjectEvent(context, db, path, version, std::move(change));
            return;
        }
        case NKikimrSchemeOp::TAlterLogin::kRemoveGroupMembership: {
            const auto& operation = login.GetRemoveGroupMembership();
            NKikimrSchemeObjectEvents::TGroupAltered change;
            change.SetGroup(operation.GetGroup());
            change.SetMember(operation.GetMember());
            change.SetAdd(false);
            PublishSchemeObjectEvent(context, db, path, version, std::move(change));
            return;
        }
        case NKikimrSchemeOp::TAlterLogin::kRemoveGroup: {
            const auto& operation = login.GetRemoveGroup();
            NKikimrSchemeObjectEvents::TGroupDropped change;
            change.SetGroup(operation.GetGroup());
            PublishSchemeObjectEvent(context, db, path, version, std::move(change));
            return;
        }
        default:
            return;
    }
}

bool OwnsPrincipals(const TSchemeShard& ss, const NKikimrSchemeOp::TModifyScheme& tx) {
    if (!tx.HasExpectedReplicationOwnerPathId()) {
        return true;
    }
    const auto& owner = tx.GetExpectedReplicationOwnerPathId();
    if (!tx.GetInternal() || owner.GetOwnerId() != ss.TabletID() || !owner.GetLocalId()) {
        return false;
    }
    const auto owned = [&](const TString& name) {
        const auto* id = ss.LoginReplicationOwners.FindPtr(name);
        return id && *id == owner.GetLocalId();
    };
    const auto& login = tx.GetAlterLogin();
    switch (login.GetAlterCase()) {
        case NKikimrSchemeOp::TAlterLogin::kCreateUser:
        case NKikimrSchemeOp::TAlterLogin::kCreateGroup:
            return true;
        case NKikimrSchemeOp::TAlterLogin::kModifyUser:
            return owned(login.GetModifyUser().GetUser());
        case NKikimrSchemeOp::TAlterLogin::kRemoveUser:
            return owned(login.GetRemoveUser().GetUser());
        case NKikimrSchemeOp::TAlterLogin::kRenameGroup:
            return owned(login.GetRenameGroup().GetGroup());
        case NKikimrSchemeOp::TAlterLogin::kRemoveGroup:
            return owned(login.GetRemoveGroup().GetGroup());
        case NKikimrSchemeOp::TAlterLogin::kAddGroupMembership:
            return owned(login.GetAddGroupMembership().GetGroup()) && owned(login.GetAddGroupMembership().GetMember());
        case NKikimrSchemeOp::TAlterLogin::kRemoveGroupMembership:
            return owned(login.GetRemoveGroupMembership().GetGroup()) && owned(login.GetRemoveGroupMembership().GetMember());
        default:
            return false;
    }
}

class TAlterLogin: public TSubOperationBase {
    virtual const char* Name() const override final { return "TAlterLogin"; }
    virtual const char* CurrentStateName() const override final { return "none"; }

public:
    using TSubOperationBase::TSubOperationBase;

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        NIceDb::TNiceDb db(context.GetTxc().DB); // do not track is there are direct writes happen
        TTabletId ssId = context.SS->SelfTabletId();
        const auto txId = OperationId.GetTxId();
        auto result = MakeHolder<TProposeResponse>(txId, ssId);
        if (!AppData()->AuthConfig.GetEnableLoginAuthentication()) {
            result->SetStatus(NKikimrScheme::StatusPreconditionFailed, "Login authentication is disabled");
        } else if (Transaction.GetWorkingDir() != context.SS->LoginProvider.Audience) {
            result->SetStatus(NKikimrScheme::StatusPreconditionFailed, "Wrong working dir");
        } else if (!OwnsPrincipals(*context.SS, Transaction)) {
            result->SetStatus(NKikimrScheme::StatusPreconditionFailed, "Refusing to modify an unowned destination principal");
        } else {
            const NKikimrConfig::TDomainsConfig::TSecurityConfig& securityConfig = context.SS->GetDomainsConfig().GetSecurityConfig();
            const NKikimrSchemeOp::TAlterLogin& alterLogin = Transaction.GetAlterLogin();

            const auto registerOwner = [&](const TString& name, ui64 owner) {
                if (owner) {
                    context.SS->LoginReplicationOwners[name] = owner;
                    db.Table<Schema::LoginSids>().Key(name).Update<Schema::LoginSids::ReplicationOwner>(owner);
                }
            };
            TParts additionalParts;

            switch (alterLogin.GetAlterCase()) {
                case NKikimrSchemeOp::TAlterLogin::kCreateUser: {
                    const auto& createUser = alterLogin.GetCreateUser();

                    NLogin::TLoginProvider::TCreateUserRequest request;
                    request.User = createUser.GetUser();
                    request.HashedPassword = createUser.GetHashedPassword();
                    request.CanLogin = createUser.GetCanLogin();
                    if (Transaction.HasExpectedReplicationOwnerPathId() && !createUser.HasHashedPassword() && !createUser.HasPassword()) {
                        std::array<unsigned char, 32> bytes;
                        if (RAND_bytes(bytes.data(), bytes.size()) != 1) {
                            result->SetStatus(NKikimrScheme::StatusNotAvailable, "Cannot initialize local credentials");
                            break;
                        }
                        request.Password = Base64Encode(TStringBuf(reinterpret_cast<const char*>(bytes.data()), bytes.size()));
                        std::replace(request.Password.begin(), request.Password.end(), '/', '_');
                    }

                    auto response = context.SS->LoginProvider.CreateUser(request);

                    if (response.Error) {
                        result->SetStatus(NKikimrScheme::StatusPreconditionFailed, response.Error);
                    } else {
                        auto& sid = context.SS->LoginProvider.Sids[createUser.GetUser()];
                        registerOwner(sid.Name, Transaction.GetExpectedReplicationOwnerPathId().GetLocalId());
                        db.Table<Schema::LoginSids>().Key(sid.Name).Update<Schema::LoginSids::SidType,
                                                                           Schema::LoginSids::PasswordHashes,
                                                                           Schema::LoginSids::CreatedAt,
                                                                           Schema::LoginSids::IsEnabled>(
                                                                            sid.Type, sid.PasswordHashes, ToMicroSeconds(sid.CreatedAt), sid.IsEnabled);

                        if (securityConfig.HasAllUsersGroup()) {
                            auto response = context.SS->LoginProvider.AddGroupMembership({
                                .Group = securityConfig.GetAllUsersGroup(),
                                .Member = createUser.GetUser(),
                            });
                            if (!response.Error) {
                                db.Table<Schema::LoginSidMembers>().Key(securityConfig.GetAllUsersGroup(), createUser.GetUser()).Update();
                            }
                        }
                        result->SetStatus(NKikimrScheme::StatusSuccess);

                        AddIsUserAdmin(createUser.GetUser(), context.SS->LoginProvider, additionalParts);
                    }
                    break;
                }
                case NKikimrSchemeOp::TAlterLogin::kModifyUser: {
                    const auto& modifyUser = alterLogin.GetModifyUser();

                    NLogin::TLoginProvider::TModifyUserRequest request;

                    request.User = modifyUser.GetUser();
                    if (modifyUser.HasHashedPassword()) {
                        request.HashedPassword = modifyUser.GetHashedPassword();
                    }

                    if (modifyUser.HasCanLogin()) {
                        request.CanLogin = modifyUser.GetCanLogin();
                    }

                    auto response = context.SS->LoginProvider.ModifyUser(request);
                    if (response.Error) {
                        result->SetStatus(NKikimrScheme::StatusPreconditionFailed, response.Error);
                    } else {
                        auto& sid = context.SS->LoginProvider.Sids[modifyUser.GetUser()];
                        db.Table<Schema::LoginSids>().Key(sid.Name).Update<Schema::LoginSids::SidType,
                                                                           Schema::LoginSids::SidHash,  // explicitly erase deprecated field
                                                                           Schema::LoginSids::PasswordHashes,
                                                                           Schema::LoginSids::IsEnabled,
                                                                           Schema::LoginSids::FailedAttemptCount>(
                                                                            sid.Type, "", sid.PasswordHashes, sid.IsEnabled, sid.FailedLoginAttemptCount);
                        result->SetStatus(NKikimrScheme::StatusSuccess);

                        AddIsUserAdmin(modifyUser.GetUser(), context.SS->LoginProvider, additionalParts);
                        AddLastSuccessfulLogin(sid, additionalParts);
                    }
                    break;
                }
                case NKikimrSchemeOp::TAlterLogin::kRemoveUser: {
                    const auto& removeUser = alterLogin.GetRemoveUser();

                    auto sid = context.SS->LoginProvider.Sids.find(removeUser.GetUser());
                    if (context.SS->LoginProvider.Sids.end() != sid) {
                        AddLastSuccessfulLogin(sid->second, additionalParts);
                    }

                    auto response = RemoveUser(context, removeUser, db);
                    if (response.Error) {
                        result->SetStatus(NKikimrScheme::StatusPreconditionFailed, response.Error);
                    } else {
                        result->SetStatus(NKikimrScheme::StatusSuccess);

                        AddIsUserAdmin(removeUser.GetUser(), context.SS->LoginProvider, additionalParts);
                    }
                    break;
                }
                case NKikimrSchemeOp::TAlterLogin::kCreateGroup: {
                    const auto& createGroup = alterLogin.GetCreateGroup();
                    const TString& group = createGroup.GetGroup();
                    auto response = context.SS->LoginProvider.CreateGroup({.Group = group});
                    if (response.Error) {
                        result->SetStatus(NKikimrScheme::StatusPreconditionFailed, response.Error);
                    } else {
                        auto& sid = context.SS->LoginProvider.Sids[group];
                        registerOwner(sid.Name, Transaction.GetExpectedReplicationOwnerPathId().GetLocalId());
                        db.Table<Schema::LoginSids>().Key(sid.Name).Update<Schema::LoginSids::SidType,
                                                                           Schema::LoginSids::CreatedAt>(sid.Type, ToMicroSeconds(sid.CreatedAt));
                        result->SetStatus(NKikimrScheme::StatusSuccess);
                    }
                    break;
                }
                case NKikimrSchemeOp::TAlterLogin::kAddGroupMembership: {
                    const auto& addGroupMembership = alterLogin.GetAddGroupMembership();
                    auto response = context.SS->LoginProvider.AddGroupMembership({
                        .Group = addGroupMembership.GetGroup(),
                        .Member = addGroupMembership.GetMember()
                    });
                    if (response.Error) {
                        result->SetStatus(NKikimrScheme::StatusPreconditionFailed, response.Error);
                    } else {
                        db.Table<Schema::LoginSidMembers>().Key(addGroupMembership.GetGroup(), addGroupMembership.GetMember()).Update();
                        result->SetStatus(NKikimrScheme::StatusSuccess);
                        if (response.Notice) {
                            result->AddNotice(response.Notice);
                        }
                    }
                    break;
                }
                case NKikimrSchemeOp::TAlterLogin::kRemoveGroupMembership: {
                    const auto& removeGroupMembership = alterLogin.GetRemoveGroupMembership();
                    auto response = context.SS->LoginProvider.RemoveGroupMembership({
                        .Group = removeGroupMembership.GetGroup(),
                        .Member = removeGroupMembership.GetMember()
                    });
                    if (response.Error) {
                        result->SetStatus(NKikimrScheme::StatusPreconditionFailed, response.Error);
                    } else {
                        db.Table<Schema::LoginSidMembers>().Key(removeGroupMembership.GetGroup(), removeGroupMembership.GetMember()).Delete();
                        result->SetStatus(NKikimrScheme::StatusSuccess);
                        if (response.Warning) {
                            result->AddWarning(response.Warning);
                        }
                    }
                    break;
                }
                case NKikimrSchemeOp::TAlterLogin::kRenameGroup: {
                    const auto& renameGroup = alterLogin.GetRenameGroup();
                    const TString& group = renameGroup.GetGroup();
                    const TString& newName = renameGroup.GetNewName();
                    auto response = context.SS->LoginProvider.RenameGroup({
                        .Group = group,
                        .NewName = newName
                    });
                    if (response.Error) {
                        result->SetStatus(NKikimrScheme::StatusPreconditionFailed, response.Error);
                    } else {
                        const auto& sid = context.SS->LoginProvider.Sids.at(newName);
                        auto& owners = context.SS->LoginReplicationOwners;
                        if (const auto* owner = owners.FindPtr(group)) {
                            registerOwner(newName, *owner);
                            owners.erase(group);
                        }
                        db.Table<Schema::LoginSids>().Key(group).Delete();
                        db.Table<Schema::LoginSids>().Key(newName).Update<Schema::LoginSids::SidType,
                            Schema::LoginSids::CreatedAt>(sid.Type, ToMicroSeconds(sid.CreatedAt));
                        for (const TString& member : sid.Members) {
                            db.Table<Schema::LoginSidMembers>().Key(group, member == newName ? group : member).Delete();
                            db.Table<Schema::LoginSidMembers>().Key(newName, member).Update();
                        }
                        for (const TString& parent : response.TouchedGroups) {
                            if (parent == newName) {
                                continue;
                            }
                            db.Table<Schema::LoginSidMembers>().Key(parent, group).Delete();
                            db.Table<Schema::LoginSidMembers>().Key(parent, newName).Update();
                        }
                        result->SetStatus(NKikimrScheme::StatusSuccess);
                    }
                    break;
                }
                case NKikimrSchemeOp::TAlterLogin::kRemoveGroup: {
                    const auto& removeGroup = alterLogin.GetRemoveGroup();
                    auto response = RemoveGroup(context, removeGroup, db);
                    if (response.Error) {
                        result->SetStatus(NKikimrScheme::StatusPreconditionFailed, response.Error);
                    } else {
                        result->SetStatus(NKikimrScheme::StatusSuccess);
                    }
                    break;
                }
                default: {
                    result->SetStatus(NKikimrScheme::StatusInvalidParameter, "Unknown alter login operation");
                    break;
                }
            }

            TString userSID, sanitizedToken;
            if (context.UserToken) {
                userSID = context.UserToken->GetUserSID();
                sanitizedToken = context.UserToken->GetSanitizedToken();
            }
            const auto status = result->Record.GetStatus();
            const auto reason = result->Record.HasReason() ? result->Record.GetReason() : TString();
            AuditLogModifySchemeOperation(Transaction, status, reason, context.SS, context.PeerName, userSID, sanitizedToken, ui64(txId), additionalParts);
        }

        if (result->Record.GetStatus() == NKikimrScheme::StatusSuccess) {
            TPathId subDomainPathId = context.SS->GetCurrentSubDomainPathId();
            TSubDomainInfo::TPtr domainPtr = context.SS->ResolveDomainInfo(subDomainPathId);
            domainPtr->UpdateSecurityState(context.SS->LoginProvider.GetSecurityState());
            domainPtr->IncSecurityStateVersion();
            context.SS->PersistSubDomainSecurityStateVersion(db, subDomainPathId, *domainPtr);
            PublishLoginChange(context, db, TPath::Init(subDomainPathId, context.SS),
                domainPtr->GetSecurityStateVersion(), Transaction.GetAlterLogin());
            context.OnComplete.PublishToSchemeBoard(OperationId, subDomainPathId);
        }

        context.OnComplete.DoneOperation(OperationId);
        return result;
    }

    void AbortPropose(TProposeContext&) override {
        Y_ABORT("no AbortPropose for TAlterLogin");
    }

    bool ProgressState(TOperationContext&) override {
        Y_ABORT("no progress state for TAlterLogin");
    }

    void AbortUnsafe(TTxId, TOperationContext&) override {
        Y_ABORT("no AbortUnsafe for TAlterLogin");
    }

    NLogin::TLoginProvider::TBasicResponse RemoveUser(TOperationContext& context, const NKikimrSchemeOp::TLoginRemoveUser& removeUser, NIceDb::TNiceDb& db) {
        const TString& user = removeUser.GetUser();

        if (!context.SS->LoginProvider.CheckUserExists(user)) {
            if (removeUser.GetMissingOk()) {
                return {}; // success
            }
            return {.Error = "User not found"};
        }

        if (auto canRemove = CanRemoveSid(context, user, "User"); canRemove.Error) {
            return canRemove;
        }

        auto removeUserResponse = context.SS->LoginProvider.RemoveUser(user);
        if (removeUserResponse.Error) {
            return removeUserResponse;
        }

        db.Table<Schema::LoginSids>().Key(user).Delete();
        context.SS->LoginReplicationOwners.erase(user);
        for (const TString& group : removeUserResponse.TouchedGroups) {
            db.Table<Schema::LoginSidMembers>().Key(group, user).Delete();
        }

        return {}; // success
    }

    NLogin::TLoginProvider::TBasicResponse RemoveGroup(TOperationContext& context, const NKikimrSchemeOp::TLoginRemoveGroup& removeGroup, NIceDb::TNiceDb& db) {
        const TString& group = removeGroup.GetGroup();

        if (!context.SS->LoginProvider.CheckGroupExists(group)) {
            if (removeGroup.GetMissingOk()) {
                return {}; // success
            }
            return {.Error = "Group not found"};
        }

        if (auto canRemove = CanRemoveSid(context, group, "Group"); canRemove.Error) {
            return canRemove;
        }

        const auto members = context.SS->LoginProvider.Sids.at(group).Members;
        auto removeGroupResponse = context.SS->LoginProvider.RemoveGroup(group);
        if (removeGroupResponse.Error) {
            return removeGroupResponse;
        }

        db.Table<Schema::LoginSids>().Key(group).Delete();
        context.SS->LoginReplicationOwners.erase(group);
        for (const auto& member : members) {
            db.Table<Schema::LoginSidMembers>().Key(group, member).Delete();
        }
        for (const TString& parent : removeGroupResponse.TouchedGroups) {
            db.Table<Schema::LoginSidMembers>().Key(parent, group).Delete();
        }

        return {}; // success
    }

    NLogin::TLoginProvider::TBasicResponse CanRemoveSid(TOperationContext& context, const TString sid, const TString& sidType) {
        if (!AppData()->FeatureFlags.GetEnableStrictAclCheck()) {
            return {};
        }

        auto subTree = context.SS->ListSubTree(context.SS->RootPathId(), context.Ctx);
        for (auto pathId : subTree) {
            TPathElement::TPtr path = context.SS->PathsById.at(pathId);
            if (path->Owner == sid) {
                auto pathStr = TPath::Init(pathId, context.SS).PathString();
                return {.Error = TStringBuilder() <<
                    sidType << " " << sid << " owns " << pathStr << " and can't be removed"};
            }
            NACLib::TACL acl(path->ACL);
            if (acl.HasAccess(sid)) {
                auto pathStr = TPath::Init(pathId, context.SS).PathString();
                return {.Error = TStringBuilder() <<
                    sidType << " " << sid << " has an ACL record on " << pathStr << " and can't be removed"};
            }
        }

        return {}; // success
    }

    void AddIsUserAdmin(const TString& user, NLogin::TLoginProvider& loginProvider, TParts& additionalParts) {
        const auto userToken = NKikimr::BuildLocalUserToken(loginProvider, user);

        if (IsAdministrator(AppData(), &userToken)) {
            additionalParts.emplace_back("login_user_level", "admin");
        }
    }

    void AddLastSuccessfulLogin(NLogin::TLoginProvider::TSidRecord& sid, TParts& additionalParts) {
        const auto duration = sid.LastSuccessfulLogin.time_since_epoch();
        const auto time = std::chrono::duration_cast<std::chrono::microseconds>(duration).count();
        if (time) {
            additionalParts.emplace_back("last_login", TInstant::MicroSeconds(time).ToString());
        }
    }
};

}

namespace NKikimr::NSchemeShard {

ISubOperation::TPtr CreateAlterLogin(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TAlterLogin>(id, tx);
}

ISubOperation::TPtr CreateAlterLogin(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state == TTxState::Invalid || state == TTxState::Propose);
    return MakeSubOperation<TAlterLogin>(id);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
