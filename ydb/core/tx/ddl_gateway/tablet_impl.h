#pragma once

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/tx/ddl_gateway/public/events.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

namespace NKikimr::NDdlGateway {

class TDdlGateway final
    : public NTabletFlatExecutor::TTabletActor<NActors::TActor<TDdlGateway>>
    , public NTabletFlatExecutor::TTabletExecutedFlat
{
public:
    static constexpr char ActorName[] = "DDL_GATEWAY";

    TDdlGateway(const NActors::TActorId& tablet, TTabletStorageInfo* info);

private:
    STFUNC(StateInit);
    STFUNC(StateWork);

    void OnActivateExecutor(const NActors::TActorContext& ctx) override;
    void OnDetach(const NActors::TActorContext& ctx) override;
    void OnTabletDead(TEvTablet::TEvTabletDead::TPtr& ev, const NActors::TActorContext& ctx) override;
    void DefaultSignalTabletActive(const NActors::TActorContext& ctx) override;

    void Handle(TEvDdlGateway::TEvForwardDdl::TPtr& ev);
    void Handle(NActors::TEvents::TEvGone::TPtr& ev);
    void Handle(TEvTabletPipe::TEvServerDisconnected::TPtr& ev);

    void StopForwarders();

    THashMap<NActors::TActorId, NActors::TActorId> ForwarderToPipeServer;
    THashMap<NActors::TActorId, THashSet<NActors::TActorId>> PipeServerToForwarders;
};

}
