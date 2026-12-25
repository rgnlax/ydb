#include "topic.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/tx/replication/scheme_events/tx_event_objects.h>

#include <util/generic/is_in.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrReplicationSchemeEvents::TTopicSettings;
using NKikimrScheme::TTxEvent;
using NKikimrScheme::TTxEventObject;

TEvent MakeTopicEvent(const TTxEventObject& object, NKikimrReplicationSchemeEvents::EEventType type) {
    return MakeEvent(object, type, NKikimrReplicationSchemeEvents::ENTITY_TYPE_TOPIC);
}

bool HasFixedPartitionCount(const NKikimrPQ::TPQTabletConfig& config) {
    return config.GetPartitionStrategy().GetPartitionStrategyType() == NKikimrPQ::TPQTabletConfig::DISABLED;
}

bool IsReplicaTopic(const TTxEventObject& topic) {
    const auto& config = topic.GetDescription().GetPersQueueGroup().GetPQTabletConfig();
    return config.GetPartitionConfig().HasMirrorFrom() || !config.GetReplicationSourceConsumer().empty();
}

bool IsTopicOfSchemeEvents(const TTxEvent& txEvent, const TTxEventObject& topic) {
    TStringBuf path = topic.GetPath();
    return path.SkipPrefix(txEvent.GetDatabase().GetPath())
        && IsIn({"/scheme_events_outbox", "/scheme_events_gateway"}, path);
}

void SetConfig(TTopicSettings& settings, const NKikimrPQ::TPQTabletConfig& config) {
    if (config.HasPartitionStrategy()) {
        *settings.MutableStrategy() = config.GetPartitionStrategy();
    }
    if (config.HasCodecs()) {
        *settings.MutableCodecs() = config.GetCodecs();
    }
    for (const auto& consumer : config.GetConsumers()) {
        if (consumer.GetType() != NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION) {
            *settings.AddConsumers() = consumer;
        }
    }
    if (config.HasLocalDC()) {
        settings.SetLocalDC(config.GetLocalDC());
    }
    if (config.HasRequireAuthRead()) {
        settings.SetRequireAuthRead(config.GetRequireAuthRead());
    }
    if (config.HasRequireAuthWrite()) {
        settings.SetRequireAuthWrite(config.GetRequireAuthWrite());
    }
    if (config.HasFormatVersion()) {
        settings.SetFormatVersion(config.GetFormatVersion());
    }
    if (config.HasMeteringMode()) {
        settings.SetMeteringMode(config.GetMeteringMode());
    }
    if (config.HasContentBasedDeduplication()) {
        settings.SetContentBasedDeduplication(config.GetContentBasedDeduplication());
    }
    if (config.HasMetricsLevel()) {
        settings.SetMetricsLevel(config.GetMetricsLevel());
    }
}

void SetPartitionConfig(TTopicSettings& settings, const NKikimrPQ::TPartitionConfig& partition) {
    if (partition.HasMaxCountInPartition()) {
        settings.SetMaxCountInPartition(partition.GetMaxCountInPartition());
    }
    if (partition.HasMaxSizeInPartition()) {
        settings.SetMaxSizeInPartition(partition.GetMaxSizeInPartition());
    }
    if (partition.HasLifetimeSeconds()) {
        settings.SetLifetimeSeconds(partition.GetLifetimeSeconds());
    }
    if (partition.HasStorageLimitBytes()) {
        settings.SetStorageLimitBytes(partition.GetStorageLimitBytes());
    }
    if (partition.HasSourceIdLifetimeSeconds()) {
        settings.SetSourceIdLifetimeSeconds(partition.GetSourceIdLifetimeSeconds());
    }
    if (partition.HasSourceIdMaxCounts()) {
        settings.SetSourceIdMaxCounts(partition.GetSourceIdMaxCounts());
    }
    if (partition.HasWriteSpeedInBytesPerSecond()) {
        settings.SetWriteSpeedInBytesPerSecond(partition.GetWriteSpeedInBytesPerSecond());
    }
    if (partition.HasBurstSize()) {
        settings.SetBurstSize(partition.GetBurstSize());
    }
    if (partition.HasWriteSpeedInMessagesPerSecond()) {
        settings.SetWriteSpeedInMessagesPerSecond(partition.GetWriteSpeedInMessagesPerSecond());
    }
    if (partition.HasBurstSizeInMessages()) {
        settings.SetBurstSizeInMessages(partition.GetBurstSizeInMessages());
    }
}

TTopicSettings MakeSettings(const NKikimrSchemeOp::TPersQueueGroupDescription& topic) {
    TTopicSettings settings;
    const auto& config = topic.GetPQTabletConfig();
    if (HasFixedPartitionCount(config)) {
        settings.SetPartitions(topic.GetTotalGroupCount());
    }
    settings.SetPartitionsPerTablet(topic.GetPartitionPerTablet());
    SetConfig(settings, config);
    SetPartitionConfig(settings, config.GetPartitionConfig());
    return settings;
}

bool HasChangedSettings(const NKikimrSchemeOp::TPersQueueGroupDescription& request) {
    return request.HasPQTabletConfig() || request.HasTotalGroupCount();
}

}

THandleResult HandleTopic(const TTxEvent& txEvent) {
    const auto* topic = FindObject(txEvent, NKikimrSchemeOp::EPathTypePersQueueGroup);
    if (!topic) {
        return MakeNoObjectError(txEvent, "topic");
    }
    if (IsTopicOfSchemeEvents(txEvent, *topic)) {
        return THandledTxEvent{};
    }
    if (HasTxType(*topic, NSchemeShard::TxDropPQGroup)) {
        auto event = MakeTopicEvent(*topic, NKikimrReplicationSchemeEvents::TOPIC_DROPPED);
        event.MutableTopicDropped()->SetName(GetObjectName(*topic));
        return THandledTxEvent{.Events = {std::move(event)}};
    }
    if (HasTxType(*topic, NSchemeShard::TxAlterPQGroup)
        && !HasChangedSettings(txEvent.GetModifyScheme().GetAlterPersQueueGroup()))
    {
        return THandledTxEvent{};
    }
    if (topic->GetParentPathType() == NKikimrSchemeOp::EPathTypeCdcStream) {
        return THandledTxEvent{.NotSupportedChanges = {"topic settings of a changefeed are not published yet"}};
    }
    if (!topic->GetDescription().HasPersQueueGroup()) {
        return MakeNoDescriptionError(txEvent, *topic);
    }
    if (IsReplicaTopic(*topic)) {
        return THandledTxEvent{};
    }

    const auto& description = topic->GetDescription().GetPersQueueGroup();
    switch (static_cast<NSchemeShard::ETxType>(topic->GetTxType())) {
        case NSchemeShard::TxCreatePQGroup: {
            auto event = MakeTopicEvent(*topic, NKikimrReplicationSchemeEvents::TOPIC_CREATED);
            auto& created = *event.MutableTopicCreated();
            created.SetName(GetObjectName(*topic));
            *created.MutableDefinition() = MakeSettings(description);
            return THandledTxEvent{.Events = {std::move(event)}};
        }
        case NSchemeShard::TxAlterPQGroup: {
            auto event = MakeTopicEvent(*topic, NKikimrReplicationSchemeEvents::TOPIC_ALTERED);
            auto& altered = *event.MutableTopicAltered();
            altered.SetName(GetObjectName(*topic));
            *altered.MutableChanges() = MakeSettings(description);
            return THandledTxEvent{.Events = {std::move(event)}};
        }
        default:
            return MakeUnexpectedTxTypeError(txEvent, *topic);
    }
}

}
