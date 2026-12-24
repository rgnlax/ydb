#include "upserted_events.h"

#include <util/generic/ptr.h>
#include <util/system/yassert.h>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

constexpr int UpsertedTypeOffset = 200;

}

bool ConvertCreatedToUpserted(NKikimrReplicationSchemeEvents::TEvent& event) {
    const int upsertedType = static_cast<int>(event.GetEventType()) + UpsertedTypeOffset;
    if (!NKikimrReplicationSchemeEvents::EEventType_IsValid(upsertedType)) {
        return false;
    }

    const auto* descriptor = event.GetDescriptor();
    const auto* reflection = event.GetReflection();
    const auto* created = descriptor->FindFieldByNumber(event.GetEventType());
    const auto* upserted = descriptor->FindFieldByNumber(upsertedType);
    Y_ABORT_UNLESS(created && upserted && created->message_type() == upserted->message_type());

    THolder<google::protobuf::Message> payload(reflection->ReleaseMessage(&event, created));
    reflection->SetAllocatedMessage(&event, payload.Release(), upserted);
    event.SetEventType(static_cast<NKikimrReplicationSchemeEvents::EEventType>(upsertedType));
    return true;
}

}
