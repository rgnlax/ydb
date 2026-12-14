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
    case NKikimrSchemeObjectEvents::TEvent::CHANGE_NOT_SET:
        return std::nullopt;
    }
    return std::nullopt;
}

}
