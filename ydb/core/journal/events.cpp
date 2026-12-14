#include "events.h"

namespace NKikimr::NJournal {

void FillEntity(NKikimrJournal::TEntity& entity, const TPathKey& key) {
    auto& path = *entity.MutablePath();
    key.PathId.ToProto(path.MutablePathId());
    path.SetPath(key.Path);
}

std::optional<EVersionAxis> GetVersionAxis(const NKikimrJournal::TEvent& event) {
    switch (event.GetChangeCase()) {
    case NKikimrJournal::TEvent::kGrantsAltered:
        return TEventTraits<NKikimrJournal::TGrantsAltered>::Axis;
    case NKikimrJournal::TEvent::kOwnerAltered:
        return TEventTraits<NKikimrJournal::TOwnerAltered>::Axis;
    case NKikimrJournal::TEvent::kUserAttributesAltered:
        return TEventTraits<NKikimrJournal::TUserAttributesAltered>::Axis;
    case NKikimrJournal::TEvent::kDirectoryCreated:
        return TEventTraits<NKikimrJournal::TDirectoryCreated>::Axis;
    case NKikimrJournal::TEvent::kDirectoryDropped:
        return TEventTraits<NKikimrJournal::TDirectoryDropped>::Axis;
    case NKikimrJournal::TEvent::CHANGE_NOT_SET:
        return std::nullopt;
    }
    return std::nullopt;
}

}
