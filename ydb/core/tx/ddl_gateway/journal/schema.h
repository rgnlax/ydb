#pragma once

#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tx/schemeshard/schemeshard_schema.h>

namespace NKikimr::NDdlGateway {

struct TDdlGatewaySchema : NIceDb::Schema {
    struct DdlIntents : Table<1> {
        struct TxId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct Intent : Column<2, NScheme::NTypeIds::String> {};

        using TKey = TableKey<TxId>;
        using TColumns = TableColumns<TxId, Intent>;
    };

    using TTables = SchemaTables<DdlIntents, NSchemeShard::Schema::TxEventLog>;
    using TSettings = SchemaSettings<
        ExecutorLogBatching<true>,
        ExecutorLogFlushPeriod<TDuration::MicroSeconds(512).GetValue()>>;
};

}
