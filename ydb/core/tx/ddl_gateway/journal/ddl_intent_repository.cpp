#include "ddl_intent_repository.h"
#include "schema.h"

#include <util/generic/yexception.h>

namespace NKikimr::NDdlGateway {

using Schema = TDdlGatewaySchema;

TLoadDdlIntentsResult TDdlIntentRepository::LoadDdlIntents(NIceDb::TNiceDb& db) const {
    auto rowset = db.Table<Schema::DdlIntents>().Range().Select();
    if (!rowset.IsReady()) {
        return {};
    }

    THashMap<ui64, NKikimrDdlGateway::TDdlIntent> txIdToIntent;
    while (!rowset.EndOfSet()) {
        auto& intent = txIdToIntent[rowset.GetValue<Schema::DdlIntents::TxId>()];
        Y_ENSURE(intent.ParseFromString(rowset.GetValue<Schema::DdlIntents::Intent>()));
        if (!rowset.Next()) {
            return {};
        }
    }
    return {true, std::move(txIdToIntent)};
}

void TDdlIntentRepository::InsertDdlIntent(
    NIceDb::TNiceDb& db,
    ui64 txId,
    const NKikimrDdlGateway::TDdlIntent& intent) const
{
    db.Table<Schema::DdlIntents>().Key(txId).Update(
        NIceDb::TUpdate<Schema::DdlIntents::Intent>(intent.SerializeAsString()));
}

void TDdlIntentRepository::DeleteDdlIntent(NIceDb::TNiceDb& db, ui64 txId) const {
    db.Table<Schema::DdlIntents>().Key(txId).Delete();
}

}
