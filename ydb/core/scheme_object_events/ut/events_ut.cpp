#include <ydb/core/scheme_object_events/column_tables.h>
#include <ydb/core/scheme_object_events/events.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSchemeObjectEvents {

Y_UNIT_TEST_SUITE(SchemeObjectEvents) {

    Y_UNIT_TEST(MakeEventFillsEntityVersionAndChange) {
        NKikimrSchemeObjectEvents::TGrantsAltered change;
        auto& ace = *change.MutableDiff()->AddDiffACE();
        ace.SetDiffType(1);
        ace.MutableACE()->SetSID("user1@as");

        const auto event = MakeEvent<NKikimrSchemeObjectEvents::TGrantsAltered>(
            TPathKey{TPathId(72075186224037888, 42), "/Root/src/orders"}, 4, change);

        UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetPath().GetPathId().GetOwnerId(), 72075186224037888);
        UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetPath().GetPathId().GetLocalId(), 42);
        UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetPath().GetPath(), "/Root/src/orders");
        UNIT_ASSERT_VALUES_EQUAL(event.GetVersion(), 4);
        UNIT_ASSERT(event.HasGrantsAltered());
        UNIT_ASSERT_VALUES_EQUAL(event.GetGrantsAltered().GetDiff().GetDiffACE(0).GetACE().GetSID(), "user1@as");
    }

    Y_UNIT_TEST(SerializedEventKeepsAllFields) {
        NKikimrSchemeObjectEvents::TUserAttributesAltered change;
        auto& attr = *change.AddAttributes();
        attr.SetKey("team");
        attr.SetValue("replication");
        change.AddRemoved("old");

        auto event = MakeEvent<NKikimrSchemeObjectEvents::TUserAttributesAltered>(
            TPathKey{TPathId(1, 2), "/Root/src/dir"}, 7, change);
        event.SetProducerId(1);
        event.SetSeqNo(17);

        NKikimrSchemeObjectEvents::TEvent parsed;
        UNIT_ASSERT(parsed.ParseFromString(event.SerializeAsString()));

        UNIT_ASSERT_VALUES_EQUAL(parsed.GetProducerId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetSeqNo(), 17);
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetVersion(), 7);
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetUserAttributesAltered().GetAttributes(0).GetValue(), "replication");
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetUserAttributesAltered().GetRemoved(0), "old");
    }

    Y_UNIT_TEST(ColumnTableCreationUsesLogicalSchemaAndSharding) {
        // given
        NKikimrSchemeOp::TColumnTableDescription table;
        table.SetColumnShardCount(2);
        auto& schema = *table.MutableSchema();
        auto& value = *schema.AddColumns();
        value.SetId(2);
        value.SetType("Utf8");
        value.SetName("value");
        value.SetTypeId(4608);
        value.MutableCreatedDefaultValue();
        auto& key = *schema.AddColumns();
        key.SetId(1);
        key.SetName("id");
        key.SetType("Uint64");
        key.SetNotNull(true);
        schema.AddKeyColumnNames("id");
        schema.SetVersion(19);
        schema.SetNextColumnId(4);
        auto& index = *schema.AddIndexes();
        index.SetId(3);
        index.SetName("by_value");
        index.MutableBloomFilter()->AddColumnIds(2);
        auto& sharding = *table.MutableSharding();
        sharding.AddColumnShards(101);
        sharding.AddShardsInfo();
        auto& hash = *sharding.MutableHashSharding();
        hash.AddColumns("id");
        hash.AddTabletsForConsistency()->SetTabletId(101);
        auto& ttl = *table.MutableTtlSettings();
        ttl.SetVersion(8);
        ttl.MutableEnabled()->AddTiers()->MutableEvictToExternalStorage()->SetStorage("/Root/src/tier");

        // when
        const auto created = MakeColumnTableCreated(table);

        // then
        const auto& result = created.GetSchema();
        UNIT_ASSERT(!result.HasVersion());
        UNIT_ASSERT(!result.HasNextColumnId());
        UNIT_ASSERT_VALUES_EQUAL(result.GetColumns(0).GetName(), "id");
        UNIT_ASSERT(result.GetColumns(0).GetNotNull());
        UNIT_ASSERT(!result.GetColumns(0).HasId());
        UNIT_ASSERT_VALUES_EQUAL(result.GetColumns(1).GetType(), "Utf8");
        UNIT_ASSERT(!result.GetColumns(1).HasTypeId());
        UNIT_ASSERT(!result.GetColumns(1).HasCreatedDefaultValue());
        UNIT_ASSERT(!result.GetIndexes(0).HasId());
        UNIT_ASSERT_VALUES_EQUAL(result.GetIndexes(0).GetBloomFilter().GetColumnIds(0), 2);
        UNIT_ASSERT_VALUES_EQUAL(created.GetColumnShardCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(created.GetSharding().ColumnShardsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(created.GetSharding().ShardsInfoSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(created.GetSharding().GetHashSharding().TabletsForConsistencySize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(created.GetSharding().GetHashSharding().GetColumns(0), "id");
        UNIT_ASSERT(!created.GetTtlSettings().HasVersion());
        UNIT_ASSERT_VALUES_EQUAL(created.GetTtlSettings().GetEnabled().GetTiers(0).GetEvictToExternalStorage().GetStorage(), "/Root/src/tier");
    }

    Y_UNIT_TEST(ColumnStoreAndTableUsePresetName) {
        // given
        NKikimrSchemeOp::TColumnStoreDescription store;
        store.SetColumnShardCount(4);
        auto& preset = *store.AddSchemaPresets();
        preset.SetId(42);
        preset.SetName("default");
        preset.MutableSchema()->AddColumns()->SetTypeId(10);
        NKikimrSchemeOp::TColumnStorageConfig storage;
        storage.SetDataChannelCount(3);
        NKikimrSchemeOp::TColumnTableDescription table;
        table.SetSchemaPresetId(42);
        table.SetSchemaPresetName("default");
        table.MutableColumnStorePathId()->SetLocalId(7);

        // when
        const auto createdStore = MakeColumnStoreCreated(store, storage);
        const auto created = MakeColumnTableCreated(table);

        // then
        UNIT_ASSERT_VALUES_EQUAL(createdStore.GetStorageConfig().GetDataChannelCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(createdStore.GetColumnShardCount(), 4);
        UNIT_ASSERT(!createdStore.GetSchemaPresets(0).HasId());
        UNIT_ASSERT(!createdStore.GetSchemaPresets(0).GetSchema().GetColumns(0).HasTypeId());
        UNIT_ASSERT_VALUES_EQUAL(createdStore.GetSchemaPresets(0).GetName(), created.GetSchemaPresetName());
        UNIT_ASSERT(!created.HasSchema());
        UNIT_ASSERT(!created.HasTtlSettings());
        UNIT_ASSERT_VALUES_EQUAL(created.GetSourceStoreId(), 7);
    }

    Y_UNIT_TEST(ColumnIndexChangePreservesParameters) {
        // given
        NKikimrSchemeOp::TAlterColumnTable alter;
        auto& schema = *alter.MutableAlterSchema();
        auto& index = *schema.AddUpsertIndexes();
        index.SetName("grams");
        index.MutableBloomNGrammFilter()->SetNGrammSize(4);
        index.MutableBloomNGrammFilter()->SetCaseSensitive(true);
        schema.AddDropIndexes("obsolete");

        // when
        const auto change = MakeColumnTableAltered(alter);

        // then
        UNIT_ASSERT_VALUES_EQUAL(change.GetAlterSchema().SerializeAsString(), schema.SerializeAsString());
        UNIT_ASSERT(!change.HasAlterTtlSettings());
    }

    Y_UNIT_TEST(VersionAxisFollowsEventType) {
        NKikimrSchemeObjectEvents::TEvent event;
        UNIT_ASSERT(!GetVersionAxis(event).has_value());

        event.MutableGrantsAltered();
        UNIT_ASSERT(GetVersionAxis(event) == EVersionAxis::Acl);

        event.MutableOwnerAltered();
        UNIT_ASSERT(GetVersionAxis(event) == EVersionAxis::Owner);

        event.MutableUserAttributesAltered();
        UNIT_ASSERT(GetVersionAxis(event) == EVersionAxis::UserAttributes);

        event.MutableDirectoryCreated();
        UNIT_ASSERT(GetVersionAxis(event) == EVersionAxis::Existence);

        event.MutableDirectoryDropped();
        UNIT_ASSERT(GetVersionAxis(event) == EVersionAxis::Existence);
    }

    Y_UNIT_TEST(BlockStoreConfigExcludesLocalBindingsAndKeyMaterial) {
        NKikimrBlockStore::TVolumeConfig config;
        config.SetBlockSize(4096);
        config.AddPartitions()->SetBlockCount(32768);
        config.AddExplicitChannelProfiles()->SetPoolKind("ssd");
        UNIT_ASSERT(IsPortableBlockStoreConfig(config));

        config.SetStoragePoolName("");
        config.SetChannelProfileId(0);
        UNIT_ASSERT(IsPortableBlockStoreConfig(config));
        config.SetStoragePoolName("source-local");
        UNIT_ASSERT(!IsPortableBlockStoreConfig(config));
        config.ClearStoragePoolName();
        config.SetChannelProfileId(42);
        UNIT_ASSERT(!IsPortableBlockStoreConfig(config));
        config.ClearChannelProfileId();

        config.SetBaseDiskTabletId(42);
        UNIT_ASSERT(!IsPortableBlockStoreConfig(config));
        config.ClearBaseDiskTabletId();

        config.MutableEncryptionDesc()->MutableEncryptedDataKey();
        UNIT_ASSERT(!IsPortableBlockStoreConfig(config));
        config.ClearEncryptionDesc();

        config.AddAgentIds("source-only");
        UNIT_ASSERT(!IsPortableBlockStoreConfig(config));
    }

    Y_UNIT_TEST(PlainVolumeOmitsEmptyBaseDiskAndPlacementBindings) {
        NKikimrBlockStore::TVolumeConfig config;
        config.SetTabletVersion(2);
        config.SetDiskId("plain");
        config.SetBlockSize(4096);
        config.AddPartitions()->SetBlockCount(32768);
        config.SetBaseDiskId("");
        config.SetBaseDiskCheckpointId("");
        config.SetBaseDiskTabletId(0);
        config.SetPlacementGroupId("");
        config.SetPlacementPartitionIndex(0);

        const auto portable = MakePortableBlockStoreConfig(config);
        UNIT_ASSERT(!IsPortableBlockStoreConfig(config));
        UNIT_ASSERT(portable && IsPortableBlockStoreConfig(*portable));
        UNIT_ASSERT_VALUES_EQUAL(portable->GetDiskId(), "plain");
        UNIT_ASSERT_VALUES_EQUAL(portable->GetPartitions(0).GetBlockCount(), 32768);
        UNIT_ASSERT(!portable->HasBaseDiskId());
        UNIT_ASSERT(!portable->HasBaseDiskCheckpointId());
        UNIT_ASSERT(!portable->HasBaseDiskTabletId());
        UNIT_ASSERT(!portable->HasPlacementGroupId());
        UNIT_ASSERT(!portable->HasPlacementPartitionIndex());

        config.SetBaseDiskId("base");
        UNIT_ASSERT(!MakePortableBlockStoreConfig(config));
        config.SetBaseDiskId("");
        config.SetBaseDiskCheckpointId("checkpoint");
        UNIT_ASSERT(!MakePortableBlockStoreConfig(config));
        config.SetBaseDiskCheckpointId("");
        config.SetBaseDiskTabletId(1);
        UNIT_ASSERT(!MakePortableBlockStoreConfig(config));
        config.SetBaseDiskTabletId(0);
        config.SetPlacementGroupId("group");
        UNIT_ASSERT(!MakePortableBlockStoreConfig(config));
        config.SetPlacementGroupId("");
        config.SetPlacementPartitionIndex(1);
        UNIT_ASSERT(!MakePortableBlockStoreConfig(config));
    }

    Y_UNIT_TEST(DirectPartitionUsesLocalDDiskPoolOnly) {
        // given
        NKikimrBlockStore::TVolumeConfig config;
        config.SetTabletVersion(3);
        config.SetDiskId("volume");
        config.SetStoragePoolName("source-ddisk-pool");
        config.SetBlockSize(4096);
        config.AddPartitions()->SetBlockCount(32768);
        config.SetVersion(7);
        config.AddExplicitChannelProfiles()->SetPoolKind("ssd");

        // when
        const auto portable = MakePortableBlockStoreConfig(config);

        // then
        UNIT_ASSERT(!IsPortableBlockStoreConfig(config));
        UNIT_ASSERT(portable && IsPortableBlockStoreConfig(*portable));
        UNIT_ASSERT(!portable->HasStoragePoolName());
        UNIT_ASSERT(!portable->HasVersion());
        UNIT_ASSERT_VALUES_EQUAL(portable->GetExplicitChannelProfiles(0).GetPoolKind(), "ssd");
        UNIT_ASSERT_VALUES_EQUAL(portable->GetDiskId(), "volume");
        UNIT_ASSERT_VALUES_EQUAL(config.GetStoragePoolName(), "source-ddisk-pool");
        config.SetTabletVersion(2);
        UNIT_ASSERT(!MakePortableBlockStoreConfig(config));
        config.SetTabletVersion(3);
        config.MutablePartitions(0)->SetType(NKikimrBlockStore::NonReplicated);
        UNIT_ASSERT(!MakePortableBlockStoreConfig(config));
        config.MutablePartitions(0)->SetType(NKikimrBlockStore::Default);
        config.AddAgentIds("source-agent");
        UNIT_ASSERT(!MakePortableBlockStoreConfig(config));
        config.ClearAgentIds();
        config.MutableEncryptionDesc()->MutableEncryptedDataKey();
        UNIT_ASSERT(!MakePortableBlockStoreConfig(config));
    }

    Y_UNIT_TEST(BlockStoreAssignmentCarriesNoMountToken) {
        NKikimrSchemeObjectEvents::TBlockStoreVolumeAssigned change;
        change.SetAssigned(true);
        change.SetTokenVersion(7);
        const auto event = MakeEvent(TPathKey{TPathId(1, 2), "/Root/src/disk"}, 7, change);

        NKikimrSchemeObjectEvents::TEvent parsed;
        UNIT_ASSERT(parsed.ParseFromString(event.SerializeAsString()));
        UNIT_ASSERT(GetVersionAxis(parsed) == EVersionAxis::Security);
        UNIT_ASSERT(parsed.GetBlockStoreVolumeAssigned().GetAssigned());
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetBlockStoreVolumeAssigned().GetTokenVersion(), 7);
        UNIT_ASSERT_VALUES_EQUAL(change.GetDescriptor()->field_count(), 2);
    }

    Y_UNIT_TEST(ClassifierPreservesExplicitFalseAndDistinguishesReset) {
        const TPathKey key{TPathId(17, 1), "/Root/src"};
        NKikimrSchemeObjectEvents::TResourcePoolClassifierCreated created;
        created.SetName("production");
        created.MutableSettings()->SetResourcePool("background");
        created.MutableSettings()->SetRank(77);
        created.MutableSettings()->SetStream(false);
        auto event = MakeEvent(key, 1, created);
        NKikimrSchemeObjectEvents::TEvent parsed;
        UNIT_ASSERT(parsed.ParseFromString(event.SerializeAsString()));
        UNIT_ASSERT(GetVersionAxis(parsed) == EVersionAxis::Existence);
        const auto& settings = parsed.GetResourcePoolClassifierCreated().GetSettings();
        UNIT_ASSERT_VALUES_EQUAL(settings.GetRank(), 77);
        UNIT_ASSERT(settings.HasStream());
        UNIT_ASSERT(!settings.GetStream());

        NKikimrSchemeObjectEvents::TResourcePoolClassifierAltered altered;
        altered.SetName("production");
        altered.MutableSettings()->CopyFrom(settings);
        altered.MutableSettings()->ClearStream();
        event = MakeEvent(key, 2, altered);
        UNIT_ASSERT(GetVersionAxis(event) == EVersionAxis::Settings);
        UNIT_ASSERT(!event.GetResourcePoolClassifierAltered().GetSettings().HasStream());

        NKikimrSchemeObjectEvents::TResourcePoolClassifierDropped dropped;
        dropped.SetName("production");
        event = MakeEvent(key, 3, dropped);
        UNIT_ASSERT(GetVersionAxis(event) == EVersionAxis::Existence);
        UNIT_ASSERT_VALUES_EQUAL(event.GetResourcePoolClassifierDropped().GetName(), "production");
    }

    Y_UNIT_TEST(EventsTopicPathIsUnderMetadata) {
        UNIT_ASSERT_VALUES_EQUAL(MakeEventsTopicPath("/Root/src"), "/Root/src/.metadata/scheme_object_events");
    }

}

}
