#pragma once

#include <ydb/core/scheme_object_events/protos/events.pb.h>

namespace NKikimr::NSchemeObjectEvents {

NKikimrSchemeObjectEvents::TColumnStoreCreated MakeColumnStoreCreated(
    const NKikimrSchemeOp::TColumnStoreDescription& store, const NKikimrSchemeOp::TColumnStorageConfig& storage);

NKikimrSchemeObjectEvents::TColumnTableCreated MakeColumnTableCreated(const NKikimrSchemeOp::TColumnTableDescription& table);

NKikimrSchemeObjectEvents::TColumnTableAltered MakeColumnTableAltered(const NKikimrSchemeOp::TAlterColumnTable& alter);

}
