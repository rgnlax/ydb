#pragma once

#include "schemeshard__scheme_object_events.h"

namespace NKikimr::NSchemeShard {

inline bool IsUserTablePath(const TPath& path) {
    const auto parent = path.Parent().Base();
    return parent->IsDirectory() || parent->IsDomainRoot();
}

void PublishIndexCreated(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, TStepId step, TTxId txId);
void PublishIndexDropped(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, TStepId step, TTxId txId);
void PublishIndexRenamed(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& from, const TPath& to, TStepId step);

void PublishTableCreated(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, const TTableInfo& table);
void PublishTableAltered(TOperationContext& context, NIceDb::TNiceDb& db, const TPath& path, const TTableInfo& table,
    const NKikimrSchemeOp::TTableDescription& previous, NKikimrSchemeObjectEvents::TTableAltered change);

}
