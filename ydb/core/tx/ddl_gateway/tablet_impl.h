#pragma once

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_intent_repository.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_journal_events.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_queue.h>
#include <ydb/core/tx/ddl_gateway/journal/schema.h>
#include <ydb/core/tx/ddl_gateway/public/events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/tx_event_log/model.h>
#include <ydb/core/tx/schemeshard/tx_event_log/repository.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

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

    class TTxInitSchema;
    class TTxInit;
    class TTxSaveIntent;
    class TTxFinishDdl;
    class TTxReadTxEvents;
    class TTxDeleteStaleTxEvents;

    struct TJournalSource {
        ui64 SchemeShardId = 0;
        NKikimrScheme::TTxEventPath Database;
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
    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev);
    void Handle(TEvDdlJournal::TEvSaveIntent::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvDdlJournal::TEvDdlAccepted::TPtr& ev);
    void Handle(TEvDdlJournal::TEvDdlFinished::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvDdlJournal::TEvWaitingDdlExpired::TPtr& ev);
    void RejectDelayedDdls();
    void Handle(TEvReadTxEvents::TPtr& ev, const NActors::TActorContext& ctx);

    void StartWork(THashMap<ui64, NKikimrDdlGateway::TDdlIntent> interruptedIntents, const NActors::TActorContext& ctx);
    void StopWork();

    bool IsJournalDatabaseResolved() const;
    void ResolveJournalDatabase();
    void ExecuteDelayedDdls();

    void ForwardDdl(TEvDdlGateway::TEvForwardDdl::TPtr ev);
    void RecordDdl(TEvDdlGateway::TEvForwardDdl::TPtr ev);
    void StartRecorder(ui64 txId);
    void ReleaseDdlQueue(ui64 txId);
    void CancelWaitingDdl(ui64 txId);
    void RejectDdl(const TEvDdlGateway::TEvForwardDdl::TPtr& ev);

    void WaitForTxEvents(TEvReadTxEvents::TPtr ev);
    void ResumeWaitingRead(const NActors::TActorContext& ctx);
    void StartStaleTxEventsCleanup(const NActors::TActorContext& ctx);

    THashMap<NActors::TActorId, NActors::TActorId> ForwarderToPipeServer;
    THashMap<NActors::TActorId, THashSet<NActors::TActorId>> PipeServerToForwarders;

    const TDdlIntentRepository IntentRepository{};
    const NSchemeShard::TTxEventLogRepository TxEventLogRepository{};
    const NSchemeShard::TTxEventLogSettings TxEventLogSettings{};

    TString JournalDatabase;
    bool JournalDatabaseChecked = false;
    bool ResolveFailureLogged = false;
    std::optional<TJournalSource> JournalSource;
    NActors::TActorId SchemeEventsSender;
    TVector<TEvDdlGateway::TEvForwardDdl::TPtr> DelayedDdls;

    TDdlQueue DdlQueue;
    THashMap<ui64, TWaitingDdl> TxIdToWaitingDdl;
    THashMap<ui64, NActors::TActorId> TxIdToRecorder;

    NSchemeShard::TTxEventLog TxEventLog;
    TEvReadTxEvents::TPtr WaitingRead;
    bool CleanupInFlight = false;
};

}
