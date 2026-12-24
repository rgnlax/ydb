#pragma once

#include <ydb/core/tx/ddl_gateway/protos/ddl_journal.pb.h>
#include <ydb/core/tx/ddl_gateway/public/events.h>

namespace NActors {
    class IActor;
}

namespace NKikimr::NDdlGateway {

NActors::IActor* CreateDdlRecorder(
    const NActors::TActorId& gateway,
    ui64 txId,
    NKikimrDdlGateway::TDdlIntent intent,
    TEvDdlGateway::TEvForwardDdl::TPtr request);

NActors::IActor* CreateInterruptedDdlRecorder(
    const NActors::TActorId& gateway,
    ui64 txId,
    NKikimrDdlGateway::TDdlIntent intent);

}
