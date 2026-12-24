#pragma once

#include <ydb/core/tx/replication/scheme_events/clients/call_result.h>
#include <ydb/library/actors/async/async.h>
#include <ydb/library/actors/core/actorid.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>

namespace NActors {
    class IActor;
}

namespace NKikimr::NReplication::NSchemeEvents {

class ITopicWriter {
public:
    using TWriteResult = TCallResult<TOk>;
    using TLastSeqNoResult = TCallResult<ui64>;

    virtual ~ITopicWriter() = default;

    virtual NActors::async<TWriteResult> Write(ui64 seqNo, TString data, TDuration timeout) const = 0;
    virtual NActors::async<TLastSeqNoResult> FindLastSeqNo(TDuration timeout) const = 0;
};

class TTopicWriterClient final : public ITopicWriter {
public:
    explicit TTopicWriterClient(NActors::TActorId writerActor);

    NActors::async<TWriteResult> Write(ui64 seqNo, TString data, TDuration timeout) const override;
    NActors::async<TLastSeqNoResult> FindLastSeqNo(TDuration timeout) const override;

private:
    const NActors::TActorId WriterActor;
};

struct TTopicWriterSettings {
    TString Database;
    TString TopicPath;
    TString ProducerId;
};

NActors::IActor* CreateTopicWriterActor(TTopicWriterSettings settings);

}
