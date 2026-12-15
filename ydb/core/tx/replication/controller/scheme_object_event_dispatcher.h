#pragma once

#include "column_snapshot.h"
#include "replication.h"
#include "schema_sync.h"

#include <ydb/core/scheme_object_events/protos/events.pb.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tx/replication/common/worker_id.h>

#include <util/generic/map.h>

#include <optional>
#include <tuple>

namespace NKikimr::NReplication::NController {

class ISchemeObjectEventHandler;

// nullopt means this event never pairs with table CDC. A zero id denotes
// an unpaired event of a type which also has a barrier-backed form.
std::optional<ui64> GetTableBarrierTxId(const NKikimrSchemeObjectEvents::TEvent& event);

class TSchemeObjectEventDispatcher {
public:
    enum class EAction {
        Acknowledge,
        Wait,
        Skip,
        Apply,
        Fail,
        RefreshCatalog,
    };

    struct TCatalogGuard {
        TPathId PathId;
        TString MirrorConsumer;
        bool IndependentTopicMirror = false;
        bool ColumnsFollowStream = false;
        TActorId SourceProxy;
        TString StaticTopicPath;
        bool AllowMissingOwner = false;
    };

    struct TDecision {
        EAction Action = EAction::Fail;
        TString DstPath;
        const ISchemeObjectEventHandler* Handler = nullptr;
        TString Error;
        std::optional<TCatalogGuard> Catalog;
        std::optional<ui64> ChangedPathId;
    };

    struct TWorkerSession {
        TWorkerId Worker;
        ui32 NodeId;
        ui64 ControllerId;
        ui64 Generation;
    };

    struct TInFlight {
        TWorkerId Worker;
        ui64 Offset = 0;
        ui64 ProducerId = 0;
        ui64 SeqNo = 0;
        ui64 SrcPathId = 0;
        TString DstPath;
        std::optional<TSchemaSyncState::TEventProbe> TopicProbe;
        ui64 Fingerprint = 0;
        TActorId Applier;
        std::optional<TColumnReplica> ColumnTable;
        TPathId AlteredColumnTable;
    };

    bool Load(NIceDb::TNiceDb& db, const THashMap<ui64, TReplication::TPtr>& replications);
    void Clear();
    void Shutdown(const TActorContext& ctx);

    TDecision Decide(TReplication& replication, ui64 targetId, NKikimrSchemeObjectEvents::TEvent& event) const;
    void Begin(const TWorkerId& worker, ui64 offset, const NKikimrSchemeObjectEvents::TEvent& event,
        const TString& dstPath, TStringBuf encodedEvent);
    void Start(const TReplication& replication, ui64 targetId, NKikimrSchemeObjectEvents::TEvent event,
        const TDecision& decision, const TWorkerSession& session, const TActorContext& ctx);
    std::optional<TInFlight> Finish(ui64 replicationId, ui64 targetId, const TActorId& applier);

    void PersistApplied(NIceDb::TNiceDb& db, ui64 replicationId, ui64 targetId, ui64 producerId, ui64 seqNo);
    void SavePath(NIceDb::TNiceDb& db, const TWorkerId& worker, ui64 producerId, ui64 srcPathId, ui64 dstPathId,
        bool observedDirectory = false);
    ui64 FindPath(const TWorkerId& worker, ui64 producerId, ui64 srcPathId) const;
    void Cancel(ui64 replicationId, ui64 targetId);
    void RemoveTarget(NIceDb::TNiceDb& db, ui64 replicationId, ui64 targetId);

private:
    TMap<std::tuple<ui64, ui64, ui64>, ui64> LastSeqNo;
    struct TPathBinding {
        ui64 Owned = 0;
        ui64 ObservedDirectory = 0;
    };

    TMap<std::tuple<ui64, ui64, ui64, ui64>, TPathBinding> PathBindings;
    TMap<std::pair<ui64, ui64>, TInFlight> InFlight;

}; // TSchemeObjectEventDispatcher

}
