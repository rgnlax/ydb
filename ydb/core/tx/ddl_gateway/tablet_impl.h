#pragma once

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_intent_repository.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_journal_events.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_queue.h>
#include <ydb/core/tx/ddl_gateway/journal/journal_controls.h>
#include <ydb/core/tx/ddl_gateway/journal/journal_repository.h>
#include <ydb/core/tx/ddl_gateway/journal/resync_list.h>
#include <ydb/core/tx/ddl_gateway/journal/schema.h>
#include <ydb/core/tx/ddl_gateway/public/events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/tx_event_log/model.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/map.h>

#include <memory>
#include <optional>

namespace NKikimr::NDdlGateway {

class TDdlGateway final
    : public NTabletFlatExecutor::TTabletActor<NActors::TActor<TDdlGateway>>
    , public NTabletFlatExecutor::TTabletExecutedFlat
{
public:
    static constexpr char ActorName[] = "DDL_GATEWAY";

    TDdlGateway(const NActors::TActorId& tablet, TTabletStorageInfo* info);

private:
    using TEvReadTxEvents = NSchemeShard::TEvSchemeShard::TEvReadTxEvents;
    using TEvStartTxEventResync = NSchemeShard::TEvSchemeShard::TEvStartTxEventResync;
    using TEvReadResyncTxEvents = NSchemeShard::TEvSchemeShard::TEvReadResyncTxEvents;

    class TTxInitSchema;
    class TTxInit;
    class TTxOpenJournal;
    class TTxCloseJournal;
    class TTxSaveIntent;
    class TTxFinishDdl;
    class TTxReadTxEvents;
    class TTxDeleteStaleTxEvents;
    class TTxStartResync;

    enum class EJournalState {
        Closed,
        Opening,
        Open,
        Closing,
        Cleaning,
    };

    struct TResync {
        ui64 SeqNo = 0;
        ui64 NextSeqNo = 0;
        TEvStartTxEventResync::TPtr Request;
        NActors::TActorId Lister;
        TVector<NKikimrDdlGateway::TDdlIntent> OverlappingDdls;
        std::shared_ptr<const TResyncList> List;
    };

    struct TJournal {
        NKikimrScheme::TTxEventPath Database;
        NSchemeShard::TTxEventLog TxEventLog;
        EJournalState State = EJournalState::Closed;
        bool CleanupInFlight = false;
        NActors::TActorId SchemeEventsSender;
        TEvReadTxEvents::TPtr WaitingRead;
        std::optional<TResync> Resync;
    };

    struct TDatabaseSearch {
        ui64 Number = 0;
        ui64 CompletedNumber = 0;
        bool IsRunning = false;
        bool IsFailureLogged = false;
    };

    struct TDelayedDdl {
        TEvDdlGateway::TEvForwardDdl::TPtr Request;
        ui64 PreviousSearchNumber = 0;
    };

    struct TRecorder {
        ui64 SchemeShardId = 0;
        NActors::TActorId ActorId;
        NKikimrDdlGateway::TDdlIntent SavedIntent;
        bool IsRecorded = false;
    };

    struct TWaitingDdl {
        NKikimrDdlGateway::TDdlIntent Intent;
        TEvDdlGateway::TEvForwardDdl::TPtr Request;
    };

    STFUNC(StateInit);
    STFUNC(StateWork);

    void OnActivateExecutor(const NActors::TActorContext& ctx) override;
    void OnDetach(const NActors::TActorContext& ctx) override;
    void OnTabletDead(TEvTablet::TEvTabletDead::TPtr& ev, const NActors::TActorContext& ctx) override;
    void DefaultSignalTabletActive(const NActors::TActorContext& ctx) override;

    void Handle(TEvDdlGateway::TEvForwardDdl::TPtr& ev);
    void Handle(NActors::TEvents::TEvGone::TPtr& ev);
    void Handle(TEvTabletPipe::TEvServerDisconnected::TPtr& ev);
    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvTxProxySchemeCache::TEvWatchNotifyDeleted::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvDdlJournal::TEvRetrySearch::TPtr& ev);
    void Handle(TEvDdlJournal::TEvSaveIntent::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvDdlJournal::TEvDdlAccepted::TPtr& ev);
    void Handle(TEvDdlJournal::TEvDdlFinished::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvDdlJournal::TEvWaitingDdlExpired::TPtr& ev);
    void Handle(TEvDdlJournal::TEvDelayedDdlExpired::TPtr& ev);
    void Handle(TEvReadTxEvents::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvStartTxEventResync::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvReadResyncTxEvents::TPtr& ev);
    void Handle(TEvDdlJournal::TEvResyncListed::TPtr& ev);

    void StartWork(THashMap<ui64, NKikimrDdlGateway::TDdlIntent> interruptedIntents, const NActors::TActorContext& ctx);
    void StopWork();

    EJournalState GetJournalState(ui64 schemeShardId) const;
    std::optional<ui64> FindOpenJournal(const TString& database) const;
    void StartSearch(const TString& database);
    TVector<TString> FindSearchedDatabases(const NKikimrDdlGateway::TEvForwardDdl& ddl) const;
    bool ApplyDatabaseState(
        const NSchemeCache::TSchemeCacheNavigate::TEntry& entry,
        const NActors::TActorContext& ctx);
    bool OpenJournal(
        const TString& database,
        const NSchemeCache::TSchemeCacheNavigate::TEntry& entry,
        const NActors::TActorContext& ctx);
    void ExecuteOpenJournal(ui64 schemeShardId, const NActors::TActorContext& ctx);
    void FinishOpenJournal(ui64 schemeShardId);
    void StopRecording(ui64 schemeShardId, EJournalState nextState);
    void CloseStaleJournals(const TString& database, ui64 schemeShardId, const NActors::TActorContext& ctx);
    void CloseJournal(ui64 schemeShardId, const NActors::TActorContext& ctx);
    void ExecuteCloseJournal(
        ui64 schemeShardId,
        TVector<ui64> interruptedTxIds,
        const NActors::TActorContext& ctx);
    void DeleteCleanJournal(NIceDb::TNiceDb& db, ui64 schemeShardId);
    TVector<ui64> CancelDdls(ui64 schemeShardId);

    bool TryExecuteDdl(TEvDdlGateway::TEvForwardDdl::TPtr& ev, ui64 previousSearchNumber);
    void ExecuteDelayedDdls();

    void CancelResync(ui64 schemeShardId);
    TVector<NKikimrDdlGateway::TDdlIntent> GetRunningDdls(ui64 schemeShardId) const;

    void ForwardDdl(TEvDdlGateway::TEvForwardDdl::TPtr ev);
    void RecordDdl(TEvDdlGateway::TEvForwardDdl::TPtr ev);
    void StartRecorder(ui64 txId);
    void ReleaseDdlQueue(ui64 txId);
    void CancelWaitingDdl(ui64 txId);
    void RejectDdl(const TEvDdlGateway::TEvForwardDdl::TPtr& ev);

    void WaitForTxEvents(ui64 schemeShardId, TEvReadTxEvents::TPtr ev);
    void ResumeWaitingRead(ui64 schemeShardId, const NActors::TActorContext& ctx);
    void StartStaleTxEventsCleanup(ui64 schemeShardId, const NActors::TActorContext& ctx);

    THashMap<NActors::TActorId, NActors::TActorId> ForwarderToPipeServer;
    THashMap<NActors::TActorId, THashSet<NActors::TActorId>> PipeServerToForwarders;

    const TDdlIntentRepository IntentRepository{};
    const TJournalRepository JournalRepository{};
    TJournalControls JournalControls;

    THashMap<ui64, TJournal> SchemeShardIdToJournal;
    TMap<TString, TDatabaseSearch> DatabaseToSearch;
    ui64 LastSearchNumber = 0;
    TMap<ui64, TDelayedDdl> DelayedDdls;
    ui64 LastDelayedDdlId = 0;

    TDdlQueue DdlQueue;
    THashMap<ui64, TWaitingDdl> TxIdToWaitingDdl;
    THashMap<ui64, TRecorder> TxIdToRecorder;
};

}
