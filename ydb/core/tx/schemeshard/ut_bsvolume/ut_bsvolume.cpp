#include <ydb/core/protos/blockstore_config.pb.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

Y_UNIT_TEST_SUITE(TBSV) {
    Y_UNIT_TEST(CleanupDroppedVolumesOnRestart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        runtime.GetAppData().DisableSchemeShardCleanupOnDropForTest = true;

        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();
        vc.SetBlockSize(4096);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.AddPartitions()->SetBlockCount(16);

        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(2)});

        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths -= 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::PathNotExist});

        env.TestWaitTabletDeletion(runtime, {TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+1});

        TestDescribeResult(DescribePath(runtime, "/MyRoot"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(0)});

        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::PathNotExist});

        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::PathNotExist});
    }

    Y_UNIT_TEST(ShardsNotLeftInShardsToDelete) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        auto initialDomainDesc = DescribePath(runtime, "/MyRoot");
        ui64 expectedDomainPaths = initialDomainDesc.GetPathDescription().GetDomainDescription().GetPathsInside();

        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolume");
        auto& vc = *vdescr.MutableVolumeConfig();
        vc.SetBlockSize(4096);
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.AddPartitions()->SetBlockCount(16);

        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths += 1;

        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolume"),
                           {NLs::Finished, NLs::PathsInsideDomain(expectedDomainPaths), NLs::ShardsInsideDomain(2)});

        TestDropBlockStoreVolume(runtime, ++txId, "/MyRoot", "BSVolume");
        env.TestWaitNotification(runtime, txId);

        expectedDomainPaths -= 1;

        env.TestWaitTabletDeletion(runtime, {TTestTxConfig::FakeHiveTablets, TTestTxConfig::FakeHiveTablets+1});

        {
            // Read user table schema from new shard;
            NKikimrMiniKQL::TResult result;
            TString err;
            NKikimrProto::EReplyStatus status = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, R"(
                                    (
                                        (let range '('('ShardIdx (Uint64 '0) (Void))))
                                        (let select '('ShardIdx))
                                        (let result (SelectRange 'ShardsToDelete range select '()))
                                        (return (AsList
                                            (SetResult 'ShardsToDelete result)
                                        ))
                                    )
                )", result, err);
            UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::EReplyStatus::OK);
            UNIT_ASSERT_VALUES_EQUAL(err, "");
            Cerr << result << Endl;
            // Bad: Value { Struct { Optional { Struct {
            //          List { Struct { Optional { Uint64: 1 } } }
            //          List { Struct { Optional { Uint64: 2 } } }
            //      } Struct { Bool: false } } } } }
            // Good: Value { Struct { Optional { Struct { } Struct { Bool: false } } } } }
            UNIT_ASSERT_VALUES_EQUAL(result.GetValue().GetStruct(0).GetOptional().GetStruct(0).ListSize(), 0);
        }
    }

    Y_UNIT_TEST(ShouldLimitBlockStoreVolumeDropRate) {
        struct TMockTimeProvider : public ITimeProvider
        {
            TInstant Time;

            TInstant Now() override
            {
                return Time;
            }
        };

        struct TTimeProviderMocker
        {
            TIntrusivePtr<ITimeProvider> OriginalTimeProvider;

            TTimeProviderMocker(TIntrusivePtr<ITimeProvider> timeProvider)
            {
                OriginalTimeProvider = NKikimr::TAppData::TimeProvider;
                NKikimr::TAppData::TimeProvider = timeProvider;
            }

            ~TTimeProviderMocker()
            {
                NKikimr::TAppData::TimeProvider = OriginalTimeProvider;
            }
        };

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        auto root = "/MyRoot";
        auto name = "BSVolume";
        auto throttled = NKikimrScheme::StatusNotAvailable;

        TestUserAttrs(runtime, ++txId, "", "MyRoot",
            AlterUserAttrs(
                {{"drop_blockstore_volume_rate_limiter_rate", "1.0"}}
            )
        );
        env.TestWaitNotification(runtime, txId);

        TestUserAttrs(runtime, ++txId, "", "MyRoot",
            AlterUserAttrs(
                {{"drop_blockstore_volume_rate_limiter_capacity", "10.0"}}
            )
        );
        env.TestWaitNotification(runtime, txId);

        TIntrusivePtr<TMockTimeProvider> mockTimeProvider =
            new TMockTimeProvider();
        TTimeProviderMocker mocker(mockTimeProvider);

        NKikimrSchemeOp::TBlockStoreVolumeDescription descr;
        descr.SetName(name);
        auto& c = *descr.MutableVolumeConfig();
        c.SetBlockSize(4096);
        for (int i = 0; i < 4; ++i) {
            c.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        }
        c.AddPartitions()->SetBlockCount(16);

        // consume all initial budget
        for (int i = 0; i < 10; ++i) {
            TestCreateBlockStoreVolume(runtime, ++txId, root, descr.DebugString());
            env.TestWaitNotification(runtime, txId);
            TestDropBlockStoreVolume(runtime, ++txId, root, name);
            env.TestWaitNotification(runtime, txId);
        }

        TestCreateBlockStoreVolume(runtime, ++txId, root, descr.DebugString());
        env.TestWaitNotification(runtime, txId);
        // drop should be throttled
        TestDropBlockStoreVolume(runtime, ++txId, root, name, 0, {throttled});
        env.TestWaitNotification(runtime, txId);

        mockTimeProvider->Time = TInstant::Seconds(1);

        // after 1 second, we should be able to drop one volume
        TestDropBlockStoreVolume(runtime, ++txId, root, name);
        env.TestWaitNotification(runtime, txId);

        TestCreateBlockStoreVolume(runtime, ++txId, root, descr.DebugString());
        env.TestWaitNotification(runtime, txId);
        // next drop should be throttled
        TestDropBlockStoreVolume(runtime, ++txId, root, name, 0, {throttled});
        env.TestWaitNotification(runtime, txId);

        // turn off rate limiter
        TestUserAttrs(runtime, ++txId, "", "MyRoot",
            AlterUserAttrs(
                {{"drop_blockstore_volume_rate_limiter_rate", "0.0"}}
            )
        );
        env.TestWaitNotification(runtime, txId);

        TestDropBlockStoreVolume(runtime, ++txId, root, name);
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(DirectVolumeRejectsInvalidGeometryBeforeConfiguration) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        constexpr ui32 blockSize = 128 * 1024;
        constexpr ui64 maxBlocks = (256ULL << 40) / blockSize;
        NKikimrSchemeOp::TBlockStoreVolumeDescription volume;
        volume.SetName("Direct");
        auto& config = *volume.MutableVolumeConfig();
        config.SetTabletVersion(3);
        config.SetDiskId("direct");
        config.SetStorageMediaKind(1);
        config.SetSizeDecreaseAllowed(true);
        config.AddPartitions()->SetBlockCount(16);
        config.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        config.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        for (ui32 i = 0; i < 3; ++i) {
            config.AddVolumeExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        }
        const auto rejectCreate = [&] {
            TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", volume.DebugString(), {NKikimrScheme::StatusInvalidParameter});
        };

        // when
        for (ui32 size : {0u, 2048u, 6144u, blockSize * 2}) {
            config.SetBlockSize(size);
            rejectCreate();
        }
        config.SetBlockSize(blockSize);
        config.MutablePartitions(0)->SetBlockCount(0);
        rejectCreate();
        config.MutablePartitions(0)->SetBlockCount(maxBlocks + 1);
        rejectCreate();
        config.MutablePartitions(0)->SetBlockCount(16);
        config.MutablePartitions(0)->SetType(NKikimrBlockStore::NonReplicated);
        rejectCreate();
        config.MutablePartitions(0)->SetType(NKikimrBlockStore::Default);
        config.AddPartitions()->SetBlockCount(16);
        rejectCreate();

        // then
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Direct"), {NLs::PathNotExist});
        config.MutablePartitions()->RemoveLast();
        TestCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", volume.DebugString());
        env.TestWaitNotification(runtime, txId);

        // when
        config.Clear();
        config.SetVersion(1);
        const auto rejectAlter = [&] {
            TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", volume.DebugString(), {NKikimrScheme::StatusInvalidParameter});
        };
        config.SetDiskId("renamed");
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", volume.DebugString(), {NKikimrScheme::StatusPreconditionFailed});
        config.ClearDiskId();
        config.SetBlockSize(4096);
        rejectAlter();
        config.ClearBlockSize();
        config.AddPartitions()->SetBlockCount(15);
        rejectAlter();
        config.MutablePartitions(0)->SetBlockCount(maxBlocks + 1);
        rejectAlter();
        config.MutablePartitions(0)->SetBlockCount(16);
        config.AddPartitions()->SetBlockCount(16);
        rejectAlter();

        // then
        config.MutablePartitions()->RemoveLast();
        config.MutablePartitions(0)->SetBlockCount(maxBlocks);
        TestAlterBlockStoreVolume(runtime, ++txId, "/MyRoot", volume.DebugString());
        env.TestWaitNotification(runtime, txId);
        const auto path = DescribePath(runtime, "/MyRoot/Direct");
        const auto& result = path.GetPathDescription().GetBlockStoreVolumeDescription();
        UNIT_ASSERT_VALUES_EQUAL(result.GetAlterVersion(), 2);
        UNIT_ASSERT_VALUES_EQUAL(result.GetVolumeConfig().GetDiskId(), "direct");
        UNIT_ASSERT_VALUES_EQUAL(result.GetVolumeConfig().GetPartitions(0).GetBlockCount(), maxBlocks);
    }

    Y_UNIT_TEST(CreateBlockStoreVolumeDirect) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        NKikimrSchemeOp::TBlockStoreVolumeDescription vdescr;
        vdescr.SetName("BSVolumeDirect");
        auto& vc = *vdescr.MutableVolumeConfig();

        // Set TabletVersion = 3 for BlockStoreVolumeDirect
        vc.SetTabletVersion(3);
        vc.SetBlockSize(4096);
        vc.AddPartitions()->SetBlockCount(16);

        // Add channel profiles for partition (only 2 channels)
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-1");
        vc.AddExplicitChannelProfiles()->SetPoolKind("pool-kind-2");

        // Add volume channel profiles for BlockStoreVolumeDirect
        vc.AddVolumeExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.AddVolumeExplicitChannelProfiles()->SetPoolKind("pool-kind-2");
        vc.AddVolumeExplicitChannelProfiles()->SetPoolKind("pool-kind-2");

        // Test that schema operation is accepted and recognizes TabletVersion=3
        AsyncCreateBlockStoreVolume(runtime, ++txId, "/MyRoot", vdescr.DebugString());

        // Wait for the operation to complete
        env.TestWaitNotification(runtime, txId);

        // Verify that the schemeshard created shards for the volume
        // With TabletVersion=3 and 1 partition, we should have 2 shards:
        // - 1 BlockStorePartitionDirect shard
        // - 1 BlockStoreVolumeDirect shard
        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolumeDirect"),
                           {NLs::PathExist, NLs::Finished});

        // Also verify the partition exists and shard count
        TestDescribeResult(DescribePath(runtime, "/MyRoot/BSVolumeDirect", true, true, true),
                           {NLs::PathExist, NLs::ShardsInsideDomain(2)});

        // Verify that the actual tablet types are BlockStoreVolumeDirect and BlockStorePartitionDirect
        ui32 volumeDirectCount = 0;
        ui32 partitionDirectCount = 0;
        for (const auto& kv : env.GetHiveState()->Tablets) {
            if (kv.second.Type == TTabletTypes::BlockStoreVolumeDirect) {
                ++volumeDirectCount;
            } else if (kv.second.Type == TTabletTypes::BlockStorePartitionDirect) {
                ++partitionDirectCount;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(volumeDirectCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(partitionDirectCount, 1);
    }
}
