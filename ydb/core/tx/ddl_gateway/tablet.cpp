#include "ddl_forwarder.h"
#include "tablet.h"
#include "tablet_impl.h"

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/engine/minikql/flat_local_tx_factory.h>
#include <ydb/library/actors/core/hfunc.h>

namespace NKikimr::NDdlGateway {

using namespace NActors;

TDdlGateway::TDdlGateway(const TActorId& tablet, TTabletStorageInfo* info)
    : TTabletActor(&TThis::StateInit)
    , TTabletExecutedFlat(info, tablet, new NMiniKQL::TMiniKQLFactory)
{
}

STFUNC(TDdlGateway::StateInit) {
    StateInitImpl(ev, SelfId());
}

STFUNC(TDdlGateway::StateWork) {
    switch (ev->GetTypeRewrite()) {
        hFunc(TEvDdlGateway::TEvForwardDdl, Handle);
        hFunc(TEvents::TEvGone, Handle);
        IgnoreFunc(TEvTabletPipe::TEvServerConnected);
        IgnoreFunc(TEvTabletPipe::TEvServerDisconnected);
        default:
            HandleDefaultEvents(ev, SelfId());
    }
}

void TDdlGateway::OnActivateExecutor(const TActorContext& ctx) {
    Become(&TThis::StateWork);
    SignalTabletActive(ctx);
}

void TDdlGateway::OnDetach(const TActorContext& ctx) {
    StopForwarders();
    Die(ctx);
}

void TDdlGateway::OnTabletDead(TEvTablet::TEvTabletDead::TPtr&, const TActorContext& ctx) {
    StopForwarders();
    Die(ctx);
}

void TDdlGateway::DefaultSignalTabletActive(const TActorContext&) {
}

void TDdlGateway::Handle(TEvDdlGateway::TEvForwardDdl::TPtr& ev) {
    Forwarders.insert(Register(CreateDdlForwarder(SelfId(), std::move(ev))));
}

void TDdlGateway::Handle(TEvents::TEvGone::TPtr& ev) {
    Forwarders.erase(ev->Sender);
}

void TDdlGateway::StopForwarders() {
    for (const auto& forwarder : Forwarders) {
        Send(forwarder, new TEvents::TEvPoison());
    }
    Forwarders.clear();
}

IActor* CreateDdlGateway(const TActorId& tablet, TTabletStorageInfo* info) {
    return new TDdlGateway(tablet, info);
}

}
