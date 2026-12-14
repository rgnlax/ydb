#pragma once

#include <ydb/core/journal/protos/events.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>

#include <util/generic/string.h>

#include <optional>

namespace NKikimr::NJournal {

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
struct TEventTraits<NKikimrJournal::TGrantsAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Acl;
    static NKikimrJournal::TGrantsAltered& MutableChange(NKikimrJournal::TEvent& event) {
        return *event.MutableGrantsAltered();
    }
};

template <>
struct TEventTraits<NKikimrJournal::TOwnerAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Owner;
    static NKikimrJournal::TOwnerAltered& MutableChange(NKikimrJournal::TEvent& event) {
        return *event.MutableOwnerAltered();
    }
};

template <>
struct TEventTraits<NKikimrJournal::TUserAttributesAltered> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::UserAttributes;
    static NKikimrJournal::TUserAttributesAltered& MutableChange(NKikimrJournal::TEvent& event) {
        return *event.MutableUserAttributesAltered();
    }
};

template <>
struct TEventTraits<NKikimrJournal::TDirectoryCreated> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrJournal::TDirectoryCreated& MutableChange(NKikimrJournal::TEvent& event) {
        return *event.MutableDirectoryCreated();
    }
};

template <>
struct TEventTraits<NKikimrJournal::TDirectoryDropped> {
    using TKey = TPathKey;
    static constexpr EVersionAxis Axis = EVersionAxis::Existence;
    static NKikimrJournal::TDirectoryDropped& MutableChange(NKikimrJournal::TEvent& event) {
        return *event.MutableDirectoryDropped();
    }
};

void FillEntity(NKikimrJournal::TEntity& entity, const TPathKey& key);

template <class TChange>
NKikimrJournal::TEvent MakeEvent(const typename TEventTraits<TChange>::TKey& key, ui64 version, TChange change) {
    NKikimrJournal::TEvent event;
    FillEntity(*event.MutableEntity(), key);
    event.SetVersion(version);
    TEventTraits<TChange>::MutableChange(event) = std::move(change);
    return event;
}

std::optional<EVersionAxis> GetVersionAxis(const NKikimrJournal::TEvent& event);

}
