#pragma once

#include <ydb/core/tablet_flat/flat_cxx_database.h>

namespace NKikimr::NDdlGateway {

struct TDdlGatewaySchema : NIceDb::Schema {
    struct DdlIntents : Table<1> {
        struct TxId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct Intent : Column<2, NScheme::NTypeIds::String> {};

        using TKey = TableKey<TxId>;
        using TColumns = TableColumns<TxId, Intent>;
    };

    struct Journals : Table<2> {
        struct SchemeShardId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct Database : Column<2, NScheme::NTypeIds::Utf8> {};
        struct FirstStoredSeqNo : Column<3, NScheme::NTypeIds::Uint64> {};
        struct StartSeqNo : Column<4, NScheme::NTypeIds::Uint64> {};
        struct EndSeqNo : Column<5, NScheme::NTypeIds::Uint64> {};
        struct StartBytes : Column<6, NScheme::NTypeIds::Uint64> {};
        struct EndBytes : Column<7, NScheme::NTypeIds::Uint64> {};
        struct Overflowed : Column<8, NScheme::NTypeIds::Bool> {};
        struct ResyncRequired : Column<9, NScheme::NTypeIds::Bool> {};

        using TKey = TableKey<SchemeShardId>;
        using TColumns = TableColumns<
            SchemeShardId,
            Database,
            FirstStoredSeqNo,
            StartSeqNo,
            EndSeqNo,
            StartBytes,
            EndBytes,
            Overflowed,
            ResyncRequired
        >;
    };

    struct TxEvents : Table<3> {
        struct SchemeShardId : Column<1, NScheme::NTypeIds::Uint64> {};
        struct SeqNo : Column<2, NScheme::NTypeIds::Uint64> {};
        struct Record : Column<3, NScheme::NTypeIds::String> {};
        struct EndBytes : Column<4, NScheme::NTypeIds::Uint64> {};

        using Precharge = NoAutoPrecharge;
        using TKey = TableKey<SchemeShardId, SeqNo>;
        using TColumns = TableColumns<SchemeShardId, SeqNo, Record, EndBytes>;
    };

    using TTables = SchemaTables<DdlIntents, Journals, TxEvents>;
    using TSettings = SchemaSettings<
        ExecutorLogBatching<true>,
        ExecutorLogFlushPeriod<TDuration::MicroSeconds(512).GetValue()>>;
};

}
