#pragma once

#include <ydb/core/base/events.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/library/actors/core/event_local.h>

#include <util/generic/vector.h>

namespace NKikimr::NSchemeObjectEvents {

template <class TChange>
struct TEventTraits;

struct TOutboxRecord {
    ui64 SeqNo = 0;
    TString Body;
};

struct TEvSchemeObjectEvents {
    enum EEv {
        EvEnqueue = EventSpaceBegin(TKikimrEvents::ES_SCHEME_OBJECT_EVENTS),
        EvDelivered,
        EvCheckNodePublished,
        EvNodePublished,
        EvTopicReplaced,
        EvEnd,
    };

    static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_SCHEME_OBJECT_EVENTS));

    struct TEvCheckNodePublished: TEventPB<TEvCheckNodePublished, NKikimrProto::TPathID, EvCheckNodePublished> {};
    struct TEvNodePublished: TEventPB<TEvNodePublished, NKikimrProto::TPathID, EvNodePublished> {};
    struct TEvTopicReplaced: TEventLocal<TEvTopicReplaced, EvTopicReplaced> {};

    struct TEvEnqueue: public TEventLocal<TEvEnqueue, EvEnqueue> {
        TVector<TOutboxRecord> Records;

        explicit TEvEnqueue(TVector<TOutboxRecord> records)
            : Records(std::move(records))
        {}
    };

    struct TEvDelivered: public TEventLocal<TEvDelivered, EvDelivered> {
        TVector<ui64> SeqNos;

        explicit TEvDelivered(TVector<ui64> seqNos)
            : SeqNos(std::move(seqNos))
        {}
    };
};

template <class TSchema>
class TOutboxDb {
    using TOutboxTable = typename TSchema::SchemeObjectEventsOutbox;
    using TStateTable = typename TSchema::SchemeObjectEventsOutboxState;

    static constexpr ui32 StateRowId = 1;

public:
    explicit TOutboxDb(NIceDb::TNiceDb& db)
        : Db(db)
    {}

    bool Load(ui64& nextSeqNo, TVector<TOutboxRecord>& records) {
        auto state = Db.Table<TStateTable>().Key(StateRowId).Select();
        auto rowset = Db.Table<TOutboxTable>().Range().Select();
        if (!state.IsReady() || !rowset.IsReady()) {
            return false;
        }

        nextSeqNo = state.IsValid() ? state.template GetValue<typename TStateTable::NextSeqNo>() : 1;

        records.clear();
        while (!rowset.EndOfSet()) {
            records.push_back(TOutboxRecord{
                .SeqNo = rowset.template GetValue<typename TOutboxTable::SeqNo>(),
                .Body = rowset.template GetValue<typename TOutboxTable::Body>(),
            });
            if (!rowset.Next()) {
                return false;
            }
        }

        return true;
    }

    void PersistRecord(const TOutboxRecord& record) {
        Db.Table<TOutboxTable>().Key(record.SeqNo).Update(
            NIceDb::TUpdate<typename TOutboxTable::Body>(record.Body));
    }

    void PersistNextSeqNo(ui64 nextSeqNo) {
        Db.Table<TStateTable>().Key(StateRowId).Update(
            NIceDb::TUpdate<typename TStateTable::NextSeqNo>(nextSeqNo));
    }

    void RemoveRecords(const TVector<ui64>& seqNos) {
        for (const ui64 seqNo : seqNos) {
            Db.Table<TOutboxTable>().Key(seqNo).Delete();
        }
    }

private:
    NIceDb::TNiceDb& Db;
};

class TOutbox {
public:
    void Init(ui64 producerId, ui64 nextSeqNo) {
        ProducerId = producerId;
        NextSeqNo = nextSeqNo;
        Initialized = true;
    }

    bool IsInitialized() const {
        return Initialized;
    }

    ui64 GetNextSeqNo() const {
        return NextSeqNo;
    }

    ui64 GetProducerId() const {
        return ProducerId;
    }

    template <class TSchema, class TChange>
    TOutboxRecord Publish(NIceDb::TNiceDb& db, const typename TEventTraits<TChange>::TKey& key, ui64 version, TChange change) {
        Y_ENSURE(Initialized);

        auto event = MakeEvent(key, version, std::move(change));
        event.SetProducerId(ProducerId);
        event.SetSeqNo(NextSeqNo++);

        TOutboxRecord record{
            .SeqNo = event.GetSeqNo(),
            .Body = event.SerializeAsString(),
        };

        TOutboxDb<TSchema> outboxDb(db);
        outboxDb.PersistRecord(record);
        outboxDb.PersistNextSeqNo(NextSeqNo);

        return record;
    }

private:
    ui64 ProducerId = 0;
    ui64 NextSeqNo = 1;
    bool Initialized = false;
};

}
