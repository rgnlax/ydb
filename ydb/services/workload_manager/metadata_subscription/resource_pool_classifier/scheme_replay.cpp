#include "scheme_events.h"
#include "object.h"

#include <ydb/core/base/path.h>
#include <ydb/services/metadata/manager/alter.h>

namespace NKikimr::NWorkloadManager {

namespace {

using namespace NMetadata::NModifications;
using namespace NMetadata::NInternal;
using TClassifier = TResourcePoolClassifierConfig;
using TActivity = IOperationsManager::EActivityType;
using TInternalContext = IOperationsManager::TInternalModificationContext;
using TOnResult = std::function<void(const TString&, bool)>;

struct TReplayStamp: TDecoderBase {
    TPathId Replication;
    ui64 Producer = 0;
    ui64 SeqNo = 0;

    bool ReadFrom(const Ydb::ResultSet& result) {
        const auto& row = result.rows(0);
        return Read(GetFieldIndex(result, "owner_id"), Replication.OwnerId, row)
            && Read(GetFieldIndex(result, "local_id"), Replication.LocalPathId, row)
            && Read(GetFieldIndex(result, "producer"), Producer, row)
            && Read(GetFieldIndex(result, "seq_no"), SeqNo, row);
    }

    TTableRecords ProgressKey(const TTableRecords& key) const {
        auto records = key;
        records.AddColumn(TYDBColumn::UInt64("owner_id"), TYDBValue::UInt64(Replication.OwnerId));
        records.AddColumn(TYDBColumn::UInt64("local_id"), TYDBValue::UInt64(Replication.LocalPathId));
        records.AddColumn(TYDBColumn::UInt64("producer"), TYDBValue::UInt64(Producer));
        return records;
    }

    std::vector<TModificationStage::TPtr> MakeStages(const TTableRecords& key, bool dropping) const {
        auto records = ProgressKey(key);
        records.AddColumn(TYDBColumn::UInt64("seq_no"), TYDBValue::UInt64(SeqNo));
        return {
            std::make_shared<TModificationStage>(records.BuildUpsertQuery(GetClassifierProgressPath())),
            std::make_shared<TModificationStage>(dropping ? key.BuildDeleteQuery(GetClassifierOwnersPath())
                : records.BuildUpsertQuery(GetClassifierOwnersPath())),
        };
    }
};

class TReplayController: public IAlterController {
public:
    explicit TReplayController(TOnResult callback)
        : OnResult(std::move(callback))
    {}

    void OnAlteringProblem(const TString& error) override {
        OnResult(error, false);
    }

    void OnAlteringFinished() override {
        OnResult({}, false);
    }

    void Retry() {
        OnResult({}, true);
    }

private:
    const TOnResult OnResult;
};

class TReplayActor: public TModificationActor<TClassifier> {
    using TBase = TModificationActor<TClassifier>;
    using TRequestResult = NMetadata::NRequest::TEvRequestResult<NMetadata::NRequest::TDialogYQLRequest>;

public:
    TReplayActor(const TTableRecord& record, const IAlterController::TPtr& controller,
        const IObjectOperationsManager<TClassifier>::TPtr& manager, const TInternalContext& context, const TReplayStamp& stamp)
        : TBase(record, controller, manager, context)
        , Stamp(stamp)
    {}

private:
    void InitState() override {
        UnsafeBecome(&TReplayActor::StateReplay);
    }

    STATEFN(StateReplay) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvRestoreFinished<TClassifier>, CheckOwner);
            hFunc(TRequestResult, CheckOwner);
            hFunc(TEvAlterPreparationProblem, CheckProgressAfterFailure);
            hFunc(TEvModificationProblem, CheckProgressAfterFailure);
            sFunc(NMetadata::NRequest::TEvRequestFailed, Retry);
            sFunc(TEvRestoreProblem, Retry);
        default:
            TBase::StateMain(ev);
        }
    }

    void Retry() {
        static_cast<TReplayController&>(*ExternalController).Retry();
        PassAway();
    }

    void CheckOwner(TEvRestoreFinished<TClassifier>::TPtr& ev) {
        TransactionId = ev->Get()->GetTransactionId();
        Current = std::move(ev->Get()->MutableObjects());
        ReadStamp();
    }

    void CheckProgressAfterFailure(TEvModificationProblem::TPtr& ev) {
        if (ev->Get()->GetErrorMessage() != UnconfirmedPoolDrop) {
            return Retry();
        }
        PreparationError = ev->Get()->GetErrorMessage();
        ReadStamp();
    }

    void CheckProgressAfterFailure(TEvAlterPreparationProblem::TPtr& ev) {
        PreparationError = ev->Get()->GetErrorMessage();
        ReadStamp();
    }

    void ReadStamp(bool owner = false) {
        ReadingOwner = owner;
        auto request = owner ? RestoreObjectIds.BuildSelectQuery(GetClassifierOwnersPath())
            : Stamp.ProgressKey(RestoreObjectIds).BuildSelectQuery(GetClassifierProgressPath());
        request.set_session_id(SessionId);
        if (PreparationError) {
            request.mutable_tx_control()->mutable_begin_tx()->mutable_serializable_read_write();
            request.mutable_tx_control()->set_commit_tx(true);
        } else {
            request.mutable_tx_control()->set_tx_id(TransactionId);
        }
        Register(new NMetadata::NRequest::TYDBCallbackRequest<NMetadata::NRequest::TDialogYQLRequest>(request, UserToken, SelfId()));
    }

    void CheckOwner(TRequestResult::TPtr& ev) {
        Ydb::Table::ExecuteQueryResult result;
        if (!ev->Get()->GetResult().operation().result().UnpackTo(&result) || result.result_sets_size() != 1) {
            return Retry();
        }
        const auto& rows = result.result_sets(0);
        TReplayStamp last;
        if (rows.rows_size() && (rows.rows_size() != 1 || !last.ReadFrom(rows))) {
            ExternalController->OnAlteringProblem("Malformed classifier ownership record");
            return PassAway();
        }
        const bool owned = Stamp.Replication == last.Replication && Stamp.Producer == last.Producer;
        if (owned && Stamp.SeqNo <= last.SeqNo) {
            ExternalController->OnAlteringFinished();
            return PassAway();
        }
        if (PreparationError) {
            ExternalController->OnAlteringProblem(*PreparationError);
            return PassAway();
        }
        if (!ReadingOwner) {
            return ReadStamp(true);
        }
        if (Context.GetActivityType() == TActivity::Create ? !Current.empty() : Current.empty() || !owned) {
            ExternalController->OnAlteringProblem("Refusing to overwrite an unowned or missing classifier");
            return PassAway();
        }
        if (Context.GetActivityType() != TActivity::Drop) {
            Current.clear();
            if (!TBase::PrepareRestoredObjects(Current)) {
                return PassAway();
            }
        }
        Current.front().SetReplay(true);
        Manager->PrepareObjectsBeforeModification(std::move(Current), InternalController, Context,
            TAlterOperationContext(SessionId, TransactionId, RestoreObjectIds));
    }

    TString GetModificationType() const override {
        return "replicate classifier";
    }

    bool ProcessPreparedObjects(TTableRecords&& records) const override {
        auto stages = Stamp.MakeStages(RestoreObjectIds, Context.GetActivityType() == TActivity::Drop);
        stages.insert(stages.begin(), Preconditions.begin(), Preconditions.end());
        const auto& token = Context.GetExternalData().GetUserToken();
        switch (Context.GetActivityType()) {
        case TActivity::Create:
            Register(new TInsertObjectsActor<TClassifier>(std::move(records), UserToken, InternalController,
                SessionId, TransactionId, token, stages, false));
            return true;
        case TActivity::Alter:
            Register(new TUpdateObjectsActor<TClassifier>(std::move(records), UserToken, InternalController,
                SessionId, TransactionId, token, stages));
            return true;
        case TActivity::Drop:
            Register(new TDeleteObjectsActor<TClassifier>(std::move(records), UserToken, InternalController,
                SessionId, TransactionId, token, stages));
            return true;
        default:
            return false;
        }
    }

    const TReplayStamp Stamp;
    std::vector<TClassifier> Current;
    bool ReadingOwner = false;
    std::optional<TString> PreparationError;
};

class TReplayCommand: public IObjectModificationCommand {
public:
    TReplayCommand(const TTableRecord& record, const TInternalContext& context, const TReplayStamp& stamp, TOnResult callback)
        : IObjectModificationCommand(record, TClassifier::GetBehaviour(), std::make_shared<TReplayController>(std::move(callback)), context)
        , Stamp(stamp)
    {}

private:
    void DoExecute() const override {
        TActivationContext::AsActorContext().Register(new TReplayActor(GetRecords().front(), GetController(),
            GetOperationsManagerFor<TClassifier>(), GetContext(), Stamp));
    }

    const TReplayStamp Stamp;
};

TString RemapPattern(const TString& pattern, const NKikimrSchemeObjectEvents::TApplyClassifier& request) {
    const auto& path = request.GetEvent().GetEntity().GetPath().GetPath();
    if (path.empty()) {
        return pattern;
    }
    const auto source = CanonizePath(path);
    if (pattern != source && !pattern.StartsWith(source + "/")) {
        return pattern;
    }
    return CanonizePath(request.GetDatabase()) + pattern.substr(source.size());
}

std::optional<TString> DecodeSettings(const NKikimrSchemeObjectEvents::TClassifierSettings& payload,
    const NKikimrSchemeObjectEvents::TApplyClassifier& request, TClassifier& classifier) {
    NResourcePool::TClassifierSettings settings;
    if (!payload.HasRank() || payload.GetRank() < 0) {
        return "Classifier event needs a resolved rank";
    }
    settings.Rank = payload.GetRank();
    if (payload.HasResourcePool()) {
        if (payload.GetResourcePool().empty() || payload.GetResourcePool().Contains('/')) {
            return "Invalid classifier resource pool";
        }
        settings.ResourcePool = payload.GetResourcePool();
    }
    if (payload.HasMemberName()) {
        settings.MemberName = payload.GetMemberName();
    }
    if (payload.HasAppName()) {
        settings.HasAppName = payload.GetAppName();
    }
    try {
        if (payload.HasFullScan()) {
            settings.HasFullScan = NResourcePool::TRegexPredicate::FromGlob(RemapPattern(payload.GetFullScan(), request));
        }
        if (payload.HasPath()) {
            settings.HasPath = NResourcePool::TRegexPredicate::FromGlob(RemapPattern(payload.GetPath(), request));
        }
    } catch (const yexception&) {
        return "Invalid classifier pattern";
    }
    if (payload.HasStream()) {
        settings.HasStream = payload.GetStream();
    }
    if (payload.GetReject()) {
        settings.Action = NResourcePool::EClassifierAction::Reject;
    }
    if (auto error = settings.Validate()) {
        return error;
    }
    classifier.SetClassifierSettings(settings);
    return std::nullopt;
}

}

void ApplyClassifierEvent(const NKikimrSchemeObjectEvents::TApplyClassifier& request, TOnResult onResult) {
    const auto& event = request.GetEvent();
    TReplayStamp stamp;
    stamp.Replication = TPathId::FromProto(request.GetReplication());
    stamp.Producer = event.GetProducerId();
    stamp.SeqNo = event.GetSeqNo();
    if (!stamp.Replication.OwnerId || !stamp.Replication.LocalPathId || !stamp.Producer || !stamp.SeqNo
        || request.GetDatabase().empty() || request.GetDatabaseId().empty())
    {
        return onResult("Missing classifier identity", false);
    }
    if (!NMetadata::NProvider::TServiceOperator::IsEnabled() || !AppData()->FeatureFlags.GetEnableSchemeObjectEvents()) {
        return onResult("Classifier replication requires metadata and scheme object events", false);
    }

    IOperationsManager::TExternalModificationContext external;
    external.SetActorSystem(TActivationContext::ActorSystem());
    external.SetDatabase(request.GetDatabase());
    external.SetDatabaseId(request.GetDatabaseId());
    TInternalContext context(external);

    TClassifier classifier;
    classifier.SetDatabase(request.GetDatabaseId());
    const NKikimrSchemeObjectEvents::TClassifierSettings* settings = nullptr;
    if (event.HasResourcePoolClassifierCreated()) {
        context.SetActivityType(TActivity::Create);
        classifier.SetName(event.GetResourcePoolClassifierCreated().GetName());
        settings = &event.GetResourcePoolClassifierCreated().GetSettings();
    } else if (event.HasResourcePoolClassifierAltered()) {
        context.SetActivityType(TActivity::Alter);
        classifier.SetName(event.GetResourcePoolClassifierAltered().GetName());
        settings = &event.GetResourcePoolClassifierAltered().GetSettings();
    } else if (event.HasResourcePoolClassifierDropped()) {
        context.SetActivityType(TActivity::Drop);
        classifier.SetName(event.GetResourcePoolClassifierDropped().GetName());
    } else {
        return onResult("Unexpected classifier operation", false);
    }
    if (classifier.GetName().empty() || classifier.GetName().Contains('/')) {
        return onResult("Invalid classifier name", false);
    }
    if (settings) {
        if (auto error = DecodeSettings(*settings, request, classifier)) {
            return onResult(*error, false);
        }
    }
    auto command = std::make_shared<TReplayCommand>(classifier.SerializeToRecord(), context, stamp, std::move(onResult));
    TActivationContext::Send(new IEventHandle(NMetadata::NProvider::MakeServiceId(TActivationContext::AsActorContext().SelfID.NodeId()),
        {}, new NMetadata::NProvider::TEvObjectsOperation(command)));
}

}
