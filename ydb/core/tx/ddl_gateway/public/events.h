#pragma once

#include <ydb/core/base/events.h>
#include <ydb/core/tx/ddl_gateway/protos/ddl_gateway.pb.h>
#include <ydb/library/actors/core/event_pb.h>

#include <util/string/builder.h>

namespace NKikimr::NDdlGateway {

struct TEvDdlGateway {
    enum EEv {
        EvForwardDdl = EventSpaceBegin(TKikimrEvents::ES_DDL_GATEWAY),
        EvSchemeShardUnavailable,

        EvEnd,
    };

    static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_DDL_GATEWAY));

    struct TEvForwardDdl
        : public NActors::TEventPB<TEvForwardDdl, NKikimrDdlGateway::TEvForwardDdl, EvForwardDdl>
    {
        TEvForwardDdl() = default;

        TEvForwardDdl(ui64 schemeShardId, NKikimrScheme::TEvModifySchemeTransaction&& ddl) {
            Record.SetSchemeShardId(schemeShardId);
            *Record.MutableModifyScheme() = std::move(ddl);
        }

        TEvForwardDdl(ui64 schemeShardId, NKikimrIndexBuilder::TEvCreateRequest&& ddl) {
            Record.SetSchemeShardId(schemeShardId);
            *Record.MutableCreateIndexBuild() = std::move(ddl);
        }

        TEvForwardDdl(ui64 schemeShardId, NKikimrSetColumnConstraint::TEvCreateRequest&& ddl) {
            Record.SetSchemeShardId(schemeShardId);
            *Record.MutableSetColumnConstraint() = std::move(ddl);
        }

        TEvForwardDdl(ui64 schemeShardId, NKikimrImport::TEvCreateImportRequest&& ddl) {
            Record.SetSchemeShardId(schemeShardId);
            *Record.MutableCreateImport() = std::move(ddl);
        }

        TString ToString() const override {
            return TStringBuilder() << ToStringHeader()
                << " { SchemeShardId: " << Record.GetSchemeShardId()
                << " Ddl: " << static_cast<int>(Record.GetDdlCase())
                << " }";
        }
    };

    struct TEvSchemeShardUnavailable
        : public NActors::TEventPB<
            TEvSchemeShardUnavailable,
            NKikimrDdlGateway::TEvSchemeShardUnavailable,
            EvSchemeShardUnavailable>
    {
        TEvSchemeShardUnavailable() = default;

        explicit TEvSchemeShardUnavailable(ui64 schemeShardId) {
            Record.SetSchemeShardId(schemeShardId);
        }
    };
};

}
