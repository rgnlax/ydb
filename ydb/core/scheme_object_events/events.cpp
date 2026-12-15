#include "events.h"

#include <util/string/builder.h>

namespace NKikimr::NSchemeObjectEvents {

TString MakeEventsTopicPath(const TString& database) {
    return TStringBuilder() << database << "/.metadata/scheme_object_events";
}

void FillEntity(NKikimrSchemeObjectEvents::TEntity& entity, const TPathKey& key) {
    auto& path = *entity.MutablePath();
    key.PathId.ToProto(path.MutablePathId());
    path.SetPath(key.Path);
}

std::optional<EVersionAxis> GetVersionAxis(const NKikimrSchemeObjectEvents::TEvent& event) {
    switch (event.GetChangeCase()) {
    case NKikimrSchemeObjectEvents::TEvent::kGrantsAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TGrantsAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kOwnerAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TOwnerAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kUserAttributesAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TUserAttributesAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kDirectoryCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TDirectoryCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kDirectoryDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TDirectoryDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kUserCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TUserCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kUserAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TUserAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kUserDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TUserDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kGroupCreated:
        return TEventTraits<NKikimrSchemeObjectEvents::TGroupCreated>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kGroupAltered:
        return TEventTraits<NKikimrSchemeObjectEvents::TGroupAltered>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::kGroupDropped:
        return TEventTraits<NKikimrSchemeObjectEvents::TGroupDropped>::Axis;
    case NKikimrSchemeObjectEvents::TEvent::CHANGE_NOT_SET:
        return std::nullopt;
    }
    return std::nullopt;
}

}
