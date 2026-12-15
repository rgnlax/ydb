#pragma once

#include <ydb/core/base/events.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/library/actors/core/event_local.h>

#include <util/generic/vector.h>

namespace NKikimr::NSchemeObjectEvents {

template <class TChange>
struct TEventTraits;

struct TEventTopicIdentity {
    TPathId Domain;
    TPathId Topic;

    bool operator==(const TEventTopicIdentity&) const = default;

    explicit operator bool() const {
        return Domain && Domain.OwnerId && Domain.LocalPathId && Topic && Topic.OwnerId && Topic.LocalPathId;
    }
};

struct TOutboxRecord {
    ui64 SeqNo = 0;
    TString Body;
    TEventTopicIdentity Destination = {};
    bool Rejected = false;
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
        const bool Rejected;

        explicit TEvDelivered(TVector<ui64> seqNos, bool rejected = false)
            : SeqNos(std::move(seqNos))
            , Rejected(rejected)
        {}
    };
};

template <class TSchema>
class TOutboxDb {
    using TOutboxTable = typename TSchema::SchemeObjectEventsOutbox;
    using TStateTable = typename TSchema::SchemeObjectEventsOutboxState;

public:
    static constexpr ui32 StateRowId = 1;

    explicit TOutboxDb(NIceDb::TNiceDb& db)
        : Db(db)
    {}

    bool Load(ui64& nextSeqNo, TVector<TOutboxRecord>& records) {
        auto state = Db.Table<TStateTable>().Key(StateRowId).Select();
        auto rowset = Db.Table<TOutboxTable>().Range().Select();
        if (!state.IsReady() || !rowset.IsReady()) {
            return false;
        }

        nextSeqNo = state.IsValid() ? state.template GetValueOrDefault<typename TStateTable::NextSeqNo>(1) : 1;

        records.clear();
        while (!rowset.EndOfSet()) {
            // Keep rejected creates visible to the owner's dependency checks on restart.
            records.push_back(TOutboxRecord{
                .SeqNo = rowset.template GetValue<typename TOutboxTable::SeqNo>(),
                .Body = rowset.template GetValue<typename TOutboxTable::Body>(),
                .Destination = {
                    TPathId(rowset.template GetValueOrDefault<typename TOutboxTable::DomainOwnerId>(0),
                            rowset.template GetValueOrDefault<typename TOutboxTable::DomainLocalId>(0)),
                    TPathId(rowset.template GetValueOrDefault<typename TOutboxTable::TopicOwnerId>(0),
                            rowset.template GetValueOrDefault<typename TOutboxTable::TopicLocalId>(0)),
                },
                .Rejected = rowset.template GetValueOrDefault<typename TOutboxTable::Rejected>(false),
            });
            if (!rowset.Next()) {
                return false;
            }
        }

        return true;
    }

    void PersistRecord(const TOutboxRecord& record) {
        Db.Table<TOutboxTable>().Key(record.SeqNo).Update(
            NIceDb::TUpdate<typename TOutboxTable::Body>(record.Body),
            NIceDb::TUpdate<typename TOutboxTable::DomainOwnerId>(record.Destination.Domain.OwnerId),
            NIceDb::TUpdate<typename TOutboxTable::DomainLocalId>(record.Destination.Domain.LocalPathId),
            NIceDb::TUpdate<typename TOutboxTable::TopicOwnerId>(record.Destination.Topic.OwnerId),
            NIceDb::TUpdate<typename TOutboxTable::TopicLocalId>(record.Destination.Topic.LocalPathId),
            NIceDb::TUpdate<typename TOutboxTable::Rejected>(false));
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

    void RejectRecords(const TVector<ui64>& seqNos) {
        for (const ui64 seqNo : seqNos) {
            Db.Table<TOutboxTable>().Key(seqNo).Update(NIceDb::TUpdate<typename TOutboxTable::Rejected>(true));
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
    TOutboxRecord Publish(NIceDb::TNiceDb& db, const typename TEventTraits<TChange>::TKey& key, ui64 version, TChange change,
            const TEventTopicIdentity& destination) {
        Y_ENSURE(Initialized);

        auto event = MakeEvent(key, version, std::move(change));
        event.SetProducerId(ProducerId);
        event.SetSeqNo(NextSeqNo++);

        TOutboxRecord record{
            .SeqNo = event.GetSeqNo(),
            .Body = event.SerializeAsString(),
            .Destination = destination,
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
