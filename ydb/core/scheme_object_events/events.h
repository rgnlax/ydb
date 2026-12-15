#pragma once

#include <ydb/core/scheme_object_events/protos/events.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>

#include <util/generic/string.h>

#include <optional>
#include <type_traits>

namespace NKikimr::NSchemeObjectEvents {

inline constexpr char TableMoveAttribute[] = "__async_replication_move";
inline constexpr char RetiredIndexAttribute[] = "__async_replication_retired_index_";

TString MakeEventsTopicPath(const TString& database);

enum class EVersionAxis: ui8 {
    Acl,
    Owner,
    UserAttributes,
    Existence,
    Settings,
    Security,
};

struct TPathKey {
    TPathId PathId;
    TString Path;
    ui64 CreateTxId = 0;
    std::optional<NKikimrSchemeOp::EPathType> PathType = std::nullopt;
};

template <class TChange>
struct TEventTraits;

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TGrantsAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Acl;
    static NKikimrSchemeObjectEvents::TGrantsAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableGrantsAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TOwnerAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Owner;
    static NKikimrSchemeObjectEvents::TOwnerAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableOwnerAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TUserAttributesAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::UserAttributes;
    static NKikimrSchemeObjectEvents::TUserAttributesAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableUserAttributesAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TDirectoryCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TDirectoryCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableDirectoryCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TDirectoryDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TDirectoryDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableDirectoryDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TUserCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Security;
    static NKikimrSchemeObjectEvents::TUserCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableUserCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TUserAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Security;
    static NKikimrSchemeObjectEvents::TUserAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableUserAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TUserDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Security;
    static NKikimrSchemeObjectEvents::TUserDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableUserDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TGroupCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Security;
    static NKikimrSchemeObjectEvents::TGroupCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableGroupCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TGroupAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Security;
    static NKikimrSchemeObjectEvents::TGroupAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableGroupAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TGroupDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Security;
    static NKikimrSchemeObjectEvents::TGroupDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableGroupDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TViewCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TViewCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableViewCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TViewDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TViewDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableViewDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TSequenceCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TSequenceCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableSequenceCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TSequenceAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TSequenceAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableSequenceAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TSequenceDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TSequenceDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableSequenceDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TCoordinationNodeCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TCoordinationNodeCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableCoordinationNodeCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TCoordinationNodeAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TCoordinationNodeAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableCoordinationNodeAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TCoordinationNodeDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TCoordinationNodeDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableCoordinationNodeDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TResourcePoolCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TResourcePoolCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableResourcePoolCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TResourcePoolAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TResourcePoolAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableResourcePoolAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TResourcePoolDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TResourcePoolDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableResourcePoolDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TSysViewCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TSysViewCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableSysViewCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TSysViewDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TSysViewDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableSysViewDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TBackupCollectionCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TBackupCollectionCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableBackupCollectionCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TBackupCollectionDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TBackupCollectionDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableBackupCollectionDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TExternalDataSourceCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TExternalDataSourceCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableExternalDataSourceCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TExternalDataSourceAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TExternalDataSourceAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableExternalDataSourceAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TExternalDataSourceDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TExternalDataSourceDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableExternalDataSourceDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TExternalTableCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TExternalTableCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableExternalTableCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TExternalTableAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TExternalTableAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableExternalTableAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TExternalTableDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TExternalTableDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableExternalTableDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TColumnStoreCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TColumnStoreCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableColumnStoreCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TColumnStoreAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TColumnStoreAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableColumnStoreAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TColumnStoreDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TColumnStoreDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableColumnStoreDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TColumnTableCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TColumnTableCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableColumnTableCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TColumnTableAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TColumnTableAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableColumnTableAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TColumnTableDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TColumnTableDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableColumnTableDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TTableCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TTableCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableTableCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TTableAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TTableAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableTableAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TTableTruncated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TTableTruncated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableTableTruncated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TTableDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TTableDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableTableDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TStatisticsCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TStatisticsCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableStatisticsCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TStatisticsDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TStatisticsDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableStatisticsDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TChangefeedCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TChangefeedCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableChangefeedCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TChangefeedAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TChangefeedAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableChangefeedAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TChangefeedDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TChangefeedDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableChangefeedDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TTopicCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TTopicCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableTopicCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TTopicAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TTopicAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableTopicAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TTopicDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TTopicDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableTopicDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TSecretCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TSecretCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableSecretCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TSecretAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TSecretAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableSecretAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TSecretDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TSecretDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableSecretDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TStreamingQueryCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TStreamingQueryCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableStreamingQueryCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TStreamingQueryAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TStreamingQueryAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableStreamingQueryAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TStreamingQueryDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TStreamingQueryDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableStreamingQueryDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TGroupRenamed> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Security;
    static NKikimrSchemeObjectEvents::TGroupRenamed& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableGroupRenamed();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TColumnConstraintsChanged> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TColumnConstraintsChanged& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableColumnConstraintsChanged();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TIndexCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TIndexCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableIndexCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TPrimaryKeyExtended> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TPrimaryKeyExtended& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutablePrimaryKeyExtended();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TIndexDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TIndexDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableIndexDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TIndexRenamed> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TIndexRenamed& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableIndexRenamed();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TIndexAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TIndexAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableIndexAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TDatabaseCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TDatabaseCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableDatabaseCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TDatabaseDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TDatabaseDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableDatabaseDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TDatabaseAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TDatabaseAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableDatabaseSettingsChanged();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TTransferCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TTransferCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableTransferCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TTransferAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TTransferAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableTransferAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TTransferDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TTransferDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableTransferDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TAsyncReplicationCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TAsyncReplicationCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableAsyncReplicationCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TAsyncReplicationAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TAsyncReplicationAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableAsyncReplicationAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TAsyncReplicationDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TAsyncReplicationDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableAsyncReplicationDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TResourcePoolClassifierCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TResourcePoolClassifierCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableResourcePoolClassifierCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TResourcePoolClassifierAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TResourcePoolClassifierAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableResourcePoolClassifierAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TResourcePoolClassifierDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TResourcePoolClassifierDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableResourcePoolClassifierDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TRateLimiterResourceCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TRateLimiterResourceCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableRateLimiterResourceCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TRateLimiterResourceAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TRateLimiterResourceAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableRateLimiterResourceAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TRateLimiterResourceDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TRateLimiterResourceDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableRateLimiterResourceDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TBlockStoreVolumeCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TBlockStoreVolumeCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableBlockStoreVolumeCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TBlockStoreVolumeDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TBlockStoreVolumeDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableBlockStoreVolumeDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TBlockStoreVolumeAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TBlockStoreVolumeAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableBlockStoreVolumeAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TBlockStoreVolumeAssigned> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Security;
    static NKikimrSchemeObjectEvents::TBlockStoreVolumeAssigned& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableBlockStoreVolumeAssigned();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TFileStoreCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TFileStoreCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableFileStoreCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TFileStoreDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TFileStoreDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableFileStoreDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TFileStoreAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TFileStoreAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableFileStoreAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TSolomonVolumeCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TSolomonVolumeCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableSolomonVolumeCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TSolomonVolumeDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TSolomonVolumeDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableSolomonVolumeDropped();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TSolomonVolumeAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Settings;
    static NKikimrSchemeObjectEvents::TSolomonVolumeAltered& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableSolomonVolumeAltered();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TBlobDepotCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TBlobDepotCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableBlobDepotCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TRtmrVolumeCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TRtmrVolumeCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableRtmrVolumeCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TTestShardSetCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TTestShardSetCreated& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableTestShardSetCreated();
    }
};

template <>
struct TEventTraits<NKikimrSchemeObjectEvents::TTestShardSetDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrSchemeObjectEvents::TTestShardSetDropped& MutableChange(NKikimrSchemeObjectEvents::TEvent& event) {
        return *event.MutableTestShardSetDropped();
    }
};

bool IsPortableBlockStoreConfig(const NKikimrBlockStore::TVolumeConfig& config);
std::optional<NKikimrBlockStore::TVolumeConfig> MakePortableBlockStoreConfig(NKikimrBlockStore::TVolumeConfig config);
void FillEntity(NKikimrSchemeObjectEvents::TEntity& entity, const TPathKey& key);

template <class TChange>
NKikimrSchemeObjectEvents::TEvent MakeEvent(const typename TEventTraits<TChange>::TKey& key, ui64 version, TChange change) {
    NKikimrSchemeObjectEvents::TEvent event;
    FillEntity(*event.MutableEntity(), key);
    event.SetVersion(version);
    if (key.PathType == NKikimrSchemeOp::EPathTypeExtSubDomain || key.PathType == NKikimrSchemeOp::EPathTypeSubDomain) {
        if constexpr (std::is_same_v<TChange, NKikimrSchemeObjectEvents::TGrantsAltered>) {
            *event.MutableDatabaseGrantsAltered() = std::move(change);
            return event;
        } else if constexpr (std::is_same_v<TChange, NKikimrSchemeObjectEvents::TOwnerAltered>) {
            *event.MutableDatabaseOwnerAltered() = std::move(change);
            return event;
        } else if constexpr (std::is_same_v<TChange, NKikimrSchemeObjectEvents::TUserAttributesAltered>) {
            *event.MutableDatabaseUserAttributesAltered() = std::move(change);
            return event;
        }
    }
    TEventTraits<TChange>::MutableChange(event) = std::move(change);
    return event;
}

std::optional<EVersionAxis> GetVersionAxis(const NKikimrSchemeObjectEvents::TEvent& event);

}
