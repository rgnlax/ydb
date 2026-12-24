#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/protos/pathid.pb.h>
#include <ydb/core/tx/replication/scheme_events/clients/schemeshard.h>
#include <ydb/core/tx/replication/scheme_events/dispatcher.h>
#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>
#include <ydb/core/tx/replication/scheme_events/replication_source/event_numbering.h>
#include <ydb/core/tx/replication/scheme_events/replication_source/topic_writer.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>
#include <ydb/library/actors/async/sleep.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/deque.h>
#include <util/generic/vector.h>

namespace NKikimr::NReplication::NSchemeEvents::NTesting {

template <typename TResult>
class TResultQueue {
public:
    void Push(TResult result) {
        Results.push_back(std::move(result));
    }

    NActors::async<TResult> WaitForNext() {
        while (Results.empty()) {
            co_await NActors::AsyncSleepFor(TDuration::Seconds(1));
        }
        auto result = std::move(Results.front());
        Results.pop_front();
        co_return result;
    }

private:
    TDeque<TResult> Results;
};

class TSchemeShardClientMock final : public ISchemeShardClient {
public:
    NActors::async<TReadTxEventsResult> ReadTxEvents(
        ui64 confirmedSeqNo,
        ui64,
        bool resyncCompleted) const override
    {
        ConfirmedSeqNos.push_back(confirmedSeqNo);
        ResyncCompletedFlags.push_back(resyncCompleted);
        co_return co_await Batches.WaitForNext();
    }

    NActors::async<TStartResyncResult> StartResync(ui64 minSeqNo) const override {
        MinSeqNos.push_back(minSeqNo);
        co_return co_await StartedResyncs.WaitForNext();
    }

    NActors::async<TReadResyncTxEventsResult> ReadResyncTxEvents(ui64 resyncSeqNo, ui64 fromIndex) const override {
        ResyncReads.push_back({resyncSeqNo, fromIndex});
        co_return co_await ResyncBatches.WaitForNext();
    }

    mutable TVector<ui64> ConfirmedSeqNos;
    mutable TVector<bool> ResyncCompletedFlags;
    mutable TVector<ui64> MinSeqNos;
    mutable TVector<std::pair<ui64, ui64>> ResyncReads;
    mutable TResultQueue<TReadTxEventsResult> Batches;
    mutable TResultQueue<TStartResyncResult> StartedResyncs;
    mutable TResultQueue<TReadResyncTxEventsResult> ResyncBatches;
};

class TTopicWriterMock final : public ITopicWriter {
public:
    struct TWrite {
        ui64 SeqNo = 0;
        NKikimrReplicationSchemeEvents::TEvent Event;
    };

    NActors::async<TWriteResult> Write(ui64 seqNo, TString data, TDuration) const override {
        auto& write = Writes.emplace_back();
        write.SeqNo = seqNo;
        UNIT_ASSERT(write.Event.ParseFromString(data));
        co_return co_await Results.WaitForNext();
    }

    NActors::async<TLastEventResult> FindLastEvent(TDuration) const override {
        co_return TLastTopicEvent{LastSeqNo, LastWrittenAt};
    }

    ui64 LastSeqNo = 0;
    TInstant LastWrittenAt = TInstant::Seconds(60);
    mutable TVector<TWrite> Writes;
    mutable TResultQueue<TWriteResult> Results;
};

constexpr ui64 SchemeShardId = 41;
inline const TString DatabasePath = "/Root";
inline const TString PoolPath = "/Root/.metadata/workload_manager/pools/pool27";
inline const TString TablePath = "/Root/orders";

inline NKikimrScheme::TTxEvent MakeTxEvent(ui64 seqNo, NKikimrSchemeOp::EOperationType operationType) {
    NKikimrScheme::TTxEvent txEvent;
    txEvent.SetSeqNo(seqNo);
    txEvent.SetTxId(560);
    txEvent.SetPlanStep(9100);
    txEvent.SetCreatedAtUs(1500000);
    txEvent.SetOperationType(static_cast<ui32>(operationType));
    txEvent.MutableModifyScheme()->SetOperationType(operationType);
    txEvent.MutableDatabase()->MutablePathId()->SetOwnerId(40);
    txEvent.MutableDatabase()->MutablePathId()->SetLocalId(9);
    txEvent.MutableDatabase()->SetPath(DatabasePath);
    return txEvent;
}

inline NKikimrScheme::TTxEventObject& AddObject(
    NKikimrScheme::TTxEvent& txEvent,
    ui64 localPathId,
    const TString& path,
    NKikimrSchemeOp::EPathType pathType,
    NSchemeShard::ETxType txType)
{
    auto& object = *txEvent.AddObjects();
    object.MutablePathId()->SetOwnerId(SchemeShardId);
    object.MutablePathId()->SetLocalId(localPathId);
    object.SetPath(path);
    object.SetPathType(pathType);
    object.SetParentPathType(NKikimrSchemeOp::EPathTypeDir);
    object.SetTxType(static_cast<ui32>(txType));
    return object;
}

inline NKikimrScheme::TTxEvent MakeCreatePoolTxEvent(ui64 seqNo) {
    auto txEvent = MakeTxEvent(seqNo, NKikimrSchemeOp::ESchemeOpCreateResourcePool);
    auto& pool = AddObject(
        txEvent, 57, PoolPath, NKikimrSchemeOp::EPathTypeResourcePool, NSchemeShard::TxCreateResourcePool);
    pool.SetVersion(3);
    auto& described = *pool.MutableDescription()->MutableResourcePoolDescription()->MutableProperties();
    (*described.MutableProperties())["concurrent_query_limit"] = "5";
    (*described.MutableProperties())["queue_size"] = "100";
    return txEvent;
}

inline NKikimrScheme::TTxEvent MakeAlterPoolTxEvent(ui64 seqNo, const TString& queryLimit) {
    auto txEvent = MakeTxEvent(seqNo, NKikimrSchemeOp::ESchemeOpAlterResourcePool);
    auto& requested = *txEvent.MutableModifyScheme()->MutableCreateResourcePool()->MutableProperties();
    (*requested.MutableProperties())["concurrent_query_limit"] = queryLimit;
    auto& pool = AddObject(
        txEvent, 57, PoolPath, NKikimrSchemeOp::EPathTypeResourcePool, NSchemeShard::TxAlterResourcePool);
    pool.SetVersion(4);
    auto& described = *pool.MutableDescription()->MutableResourcePoolDescription()->MutableProperties();
    (*described.MutableProperties())["concurrent_query_limit"] = queryLimit;
    (*described.MutableProperties())["queue_size"] = "100";
    return txEvent;
}

inline NKikimrScheme::TTxEvent MakeDropPoolTxEvent(ui64 seqNo) {
    auto txEvent = MakeTxEvent(seqNo, NKikimrSchemeOp::ESchemeOpDropResourcePool);
    AddObject(txEvent, 57, PoolPath, NKikimrSchemeOp::EPathTypeResourcePool, NSchemeShard::TxDropResourcePool);
    return txEvent;
}

inline void AddIndexObjects(
    NKikimrScheme::TTxEvent& txEvent,
    NSchemeShard::ETxType indexTxType,
    NSchemeShard::ETxType implTableTxType)
{
    auto& index = AddObject(
        txEvent, 43, TablePath + "/by_name", NKikimrSchemeOp::EPathTypeTableIndex, indexTxType);
    index.SetParentPathType(NKikimrSchemeOp::EPathTypeTable);
    auto& implTable = AddObject(
        txEvent, 44, TablePath + "/by_name/indexImplTable", NKikimrSchemeOp::EPathTypeTable, implTableTxType);
    implTable.SetParentPathType(NKikimrSchemeOp::EPathTypeTableIndex);
}

inline void DescribeIndexedTable(NKikimrScheme::TTxEventObject& object) {
    auto& table = *object.MutableDescription()->MutableTable();
    table.SetName("orders");
    auto& id = *table.AddColumns();
    id.SetName("id");
    id.SetType("Uint64");
    id.SetNotNull(true);
    auto& name = *table.AddColumns();
    name.SetName("name");
    name.SetType("Utf8");
    table.AddKeyColumnNames("id");
    auto& index = *table.AddTableIndexes();
    index.SetName("by_name");
    index.SetPathOwnerId(SchemeShardId);
    index.SetLocalPathId(43);
    index.SetType(NKikimrSchemeOp::EIndexTypeGlobal);
    index.SetState(NKikimrSchemeOp::EIndexStateReady);
    index.AddKeyColumnNames("name");
}

inline NKikimrScheme::TTxEvent MakeCreateIndexedTableTxEvent(ui64 seqNo) {
    auto txEvent = MakeTxEvent(seqNo, NKikimrSchemeOp::ESchemeOpCreateIndexedTable);
    auto& table = AddObject(txEvent, 42, TablePath, NKikimrSchemeOp::EPathTypeTable, NSchemeShard::TxCreateTable);
    table.SetVersion(1);
    DescribeIndexedTable(table);
    AddIndexObjects(txEvent, NSchemeShard::TxCreateTableIndex, NSchemeShard::TxCreateTable);
    return txEvent;
}

inline THandledTxEvent HandleSuccessfully(const NKikimrScheme::TTxEvent& txEvent) {
    auto result = HandleTxEvent(txEvent);
    if (const auto* error = std::get_if<TError>(&result)) {
        UNIT_FAIL(error->Message);
    }
    return std::get<THandledTxEvent>(std::move(result));
}

inline TError MakeUnavailable() {
    return TError{Ydb::StatusIds::UNAVAILABLE, "unavailable"};
}

}
