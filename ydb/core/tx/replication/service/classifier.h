#pragma once

#include "service.h"

#include <ydb/core/scheme_object_events/protos/events.pb.h>

namespace NKikimr::NReplication {

struct TEvApplyClassifier: public TEventPB<TEvApplyClassifier, NKikimrSchemeObjectEvents::TApplyClassifier,
    TEvService::EvApplyClassifier> {};

struct TEvApplyClassifierResult: public TEventPB<TEvApplyClassifierResult, NKikimrSchemeObjectEvents::TApplyClassifierResult,
    TEvService::EvApplyClassifierResult> {};

}
