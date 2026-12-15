#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard__scheme_object_events.h"
#include "schemeshard_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace {

using namespace NKikimr;
using namespace NSchemeShard;

class TAssignBlockStoreVolume: public TSubOperationBase {
    virtual const char* Name() const override final { return "TAssignBlockStoreVolume"; }
    virtual const char* CurrentStateName() const override final { return "none"; }

    public:
    using TSubOperationBase::TSubOperationBase;

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        const TString& parentPathStr = Transaction.GetWorkingDir();
        const auto& assignment = Transaction.GetAssignBlockStoreVolume();
        const auto& name = assignment.GetName();
        const auto& mountToken = assignment.GetNewMountToken();
        const auto version = assignment.GetTokenVersion();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", TStringBuilder() << parentPathStr << "/" << name},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusSuccess, ui64(OperationId.GetTxId()), context.SS->TabletID());

        TPath path = TPath::Resolve(parentPathStr, context.SS).Dive(name);

        {
            TPath::TChecker checks = path.Check();
            checks
                .NotEmpty()
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .IsBlockStoreVolume()
                .NotUnderDeleting()
                .IsCommonSensePath(); //forbid alter impl index tables

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        if (!context.SS->BlockStoreVolumes.contains(path.Base()->PathId)) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "Specified path is not a block store volume");
            return result;
        }

        TBlockStoreVolumeInfo::TPtr volume = context.SS->BlockStoreVolumes.at(path.Base()->PathId);
        if (volume->AlterVersion == 0) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, "Block store volume is not created yet");
            return result;
        }

        if (context.IsSchemeObjectEvent && !NBSVState::CheckDirectReplica(*volume, *result)) {
            return result;
        }
        if (context.IsSchemeObjectEvent && (!volume->MountToken.empty() || !mountToken.empty()
            || !assignment.HasTokenVersion() || Transaction.GetApplyIf().size() != 1
            || Transaction.GetApplyIf(0).GetPathId() != path.Base()->PathId.LocalPathId))
        {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, "Cannot change a local BlockStore assignment through replication");
            return result;
        }

        const bool checkVersion = version || (Transaction.GetInternal() && assignment.HasTokenVersion());
        if (checkVersion && version != volume->TokenVersion) {
            result->SetError(
                NKikimrScheme::StatusPreconditionFailed,
                "Wrong version in Assign Volume");
            return result;
        }

        TString errStr;
        if (!context.SS->CheckApplyIf(Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, errStr);
            return result;
        }

        NIceDb::TNiceDb db(context.GetDB());

        volume->MountToken = mountToken;
        ++volume->TokenVersion;
        context.SS->PersistBlockStoreVolumeMountToken(db, path.Base()->PathId, volume);

        NKikimrSchemeObjectEvents::TBlockStoreVolumeAssigned change;
        change.SetAssigned(!mountToken.empty());
        change.SetTokenVersion(volume->TokenVersion);
        PublishSchemeObjectEvent(context, db, path, volume->TokenVersion, std::move(change));

        context.OnComplete.PublishToSchemeBoard(OperationId, path.Base()->PathId);

        context.OnComplete.DoneOperation(OperationId);
        return result;
    }

    void AbortPropose(TProposeContext&) override {
        Y_ABORT("no AbortPropose for TAssignBlockStoreVolume");
    }

    bool ProgressState(TOperationContext&) override {
        Y_ABORT("no progress state for assign bsc");
    }

    void AbortUnsafe(TTxId, TOperationContext&) override {
        Y_ABORT("no AbortUnsafe for assign bsc");
    }
};

}

namespace NKikimr::NSchemeShard {

ISubOperation::TPtr CreateAssignBSV(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TAssignBlockStoreVolume>(id, tx);
}

ISubOperation::TPtr CreateAssignBSV(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state == TTxState::Invalid || state == TTxState::Propose);
    return MakeSubOperation<TAssignBlockStoreVolume>(id);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
