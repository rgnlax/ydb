#pragma once

#include <ydb/core/scheme_object_events/protos/events.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>

#include <util/generic/string.h>

#include <optional>

namespace NKikimr::NSchemeObjectEvents {

TString MakeEventsTopicPath(const TString& database);

enum class EVersionAxis: ui8 {
    Acl,
    Owner,
    UserAttributes,
    Existence,
};

struct TPathKey {
    TPathId PathId;
    TString Path;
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

void FillEntity(NKikimrSchemeObjectEvents::TEntity& entity, const TPathKey& key);

template <class TChange>
NKikimrSchemeObjectEvents::TEvent MakeEvent(const typename TEventTraits<TChange>::TKey& key, ui64 version, TChange change) {
    NKikimrSchemeObjectEvents::TEvent event;
    FillEntity(*event.MutableEntity(), key);
    event.SetVersion(version);
    TEventTraits<TChange>::MutableChange(event) = std::move(change);
    return event;
}

std::optional<EVersionAxis> GetVersionAxis(const NKikimrSchemeObjectEvents::TEvent& event);

}
