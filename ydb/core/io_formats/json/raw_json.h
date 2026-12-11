#pragma once

#include <util/generic/string.h>

#include <optional>

namespace NKikimr::NFormats {

std::optional<TString> CompactRawJsonString(TStringBuf json);
std::optional<TString> ExtractRawJsonString(TStringBuf json, TStringBuf section, TStringBuf member);

} // namespace NKikimr::NFormats
