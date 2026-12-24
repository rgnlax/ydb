#include "ddl_forwarder.h"
#include "tablet.h"
#include "tablet_impl.h"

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
        hFunc(TEvTabletPipe::TEvServerDisconnected, Handle);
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
    const TActorId pipeServer = ev->Recipient;
    const TActorId forwarder = Register(CreateDdlForwarder(SelfId(), std::move(ev)));
    ForwarderToPipeServer.emplace(forwarder, pipeServer);
    PipeServerToForwarders[pipeServer].insert(forwarder);
}

void TDdlGateway::Handle(TEvents::TEvGone::TPtr& ev) {
    const auto forwarder = ForwarderToPipeServer.find(ev->Sender);
    if (forwarder == ForwarderToPipeServer.end()) {
        return;
    }

    const auto neighbours = PipeServerToForwarders.find(forwarder->second);
    neighbours->second.erase(ev->Sender);
    if (neighbours->second.empty()) {
        PipeServerToForwarders.erase(neighbours);
    }
    ForwarderToPipeServer.erase(forwarder);
}

void TDdlGateway::Handle(TEvTabletPipe::TEvServerDisconnected::TPtr& ev) {
    const auto forwarders = PipeServerToForwarders.find(ev->Get()->ServerId);
    if (forwarders == PipeServerToForwarders.end()) {
        return;
    }
    for (const auto& forwarder : forwarders->second) {
        Send(forwarder, new TEvents::TEvPoison());
    }
}

void TDdlGateway::StopForwarders() {
    for (const auto& [forwarder, _] : ForwarderToPipeServer) {
        Send(forwarder, new TEvents::TEvPoison());
    }
    ForwarderToPipeServer.clear();
    PipeServerToForwarders.clear();
}

IActor* CreateDdlGateway(const TActorId& tablet, TTabletStorageInfo* info) {
    return new TDdlGateway(tablet, info);
}

}
