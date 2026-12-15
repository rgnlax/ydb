#pragma once

#include "schemeshard__operation_part.h"
#include "schemeshard_impl.h"
#include "schemeshard_path.h"
#include "schemeshard_schema.h"
#include "user_attributes.h"

#include <ydb/core/scheme_object_events/events.h>
#include <ydb/core/scheme_object_events/outbox.h>
#include <ydb/core/scheme_object_events/sender.h>

namespace NKikimr::NSchemeShard {

NKikimrSchemeOp::TKeyValueStorageConfig MakeStorageConfigForEvent(const TSchemeShard& ss, const TTxState& txState);
NKikimrSchemeObjectEvents::TGrantsAltered MakeGrantsAltered(const TString& diffAcl, const TString& acl);
NKikimrSchemeObjectEvents::TOwnerAltered MakeOwnerAltered(const TString& owner);
NKikimrSchemeObjectEvents::TUserAttributesAltered MakeUserAttributesAltered(const TUserAttributes& previous, const TUserAttributes& current);

template <class TChange>
ui64 EnqueueSchemeObjectEvent(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, ui64 version, TChange change,
        std::optional<TPathId> objectId = std::nullopt)
{
    auto record = context.SS->SchemeObjectEventsOutbox.Publish<Schema>(db,
        NSchemeObjectEvents::TPathKey{objectId.value_or(path.Base()->PathId), path.PathString(), ui64(path.Base()->CreateTxId), path.Base()->PathType},
        version, std::move(change));
    const auto seqNo = record.SeqNo;
    if (context.SS->SchemeObjectEventSender) {
        context.OnComplete.Send(context.SS->SchemeObjectEventSender,
            new NSchemeObjectEvents::TEvSchemeObjectEvents::TEvEnqueue(TVector<NSchemeObjectEvents::TOutboxRecord>{std::move(record)}));
    }
    return seqNo;
}

template <class TChange>
ui64 PublishSchemeObjectEvent(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, ui64 version, TChange change,
        std::optional<TPathId> objectId = std::nullopt)
{
    if (!context.SS->AreSchemeObjectEventsEnabledFor(path)) {
        return 0;
    }
    return EnqueueSchemeObjectEvent(context, db, path, version, std::move(change), objectId);
}

}
