#include "replication_source.h"
#include "scheme_events_sender.h"
#include "topic_writer.h"

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/string/builder.h>

#include <memory>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

class TSchemeEventsSender final : public NActors::TActorBootstrapped<TSchemeEventsSender> {
public:
    static constexpr char ActorName[] = "SCHEME_EVENTS_SENDER";

    TSchemeEventsSender(ui64 journalTabletId, ui64 schemeShardId, const TString& database, const TString& topicPath)
        : JournalTabletId(journalTabletId)
        , SchemeShardId(schemeShardId)
        , Database(database)
        , TopicPath(topicPath)
    {
    }

    void Bootstrap() {
        TopicWriterActor = Register(CreateTopicWriterActor({
            .Database = Database,
            .TopicPath = TopicPath,
            .ProducerId = TStringBuilder() << "schemeshard-" << SchemeShardId,
        }));
        ReplicationSourceActor = Register(CreateReplicationSource(SchemeShardId, Database, {
            .SchemeShard = std::make_shared<TSchemeShardClient>(JournalTabletId, Database),
            .TopicWriter = std::make_shared<TTopicWriterClient>(TopicWriterActor),
        }));
        Become(&TThis::StateWork);
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            sFunc(NActors::TEvents::TEvPoison, PassAway);
        }
    }

    void PassAway() override {
        Send(ReplicationSourceActor, new NActors::TEvents::TEvPoison());
        Send(TopicWriterActor, new NActors::TEvents::TEvPoison());
        TActorBootstrapped::PassAway();
    }

    const ui64 JournalTabletId;
    const ui64 SchemeShardId;
    const TString Database;
    const TString TopicPath;
    NActors::TActorId TopicWriterActor;
    NActors::TActorId ReplicationSourceActor;
};

}

NActors::IActor* CreateSchemeEventsSender(
    ui64 journalTabletId,
    ui64 schemeShardId,
    const TString& database,
    const TString& topicPath)
{
    return new TSchemeEventsSender(journalTabletId, schemeShardId, database, topicPath);
}

}
