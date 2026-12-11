#pragma once

#include <util/generic/hash.h>
#include <util/generic/string.h>

#include <functional>
#include <optional>

namespace NKikimr::NFormats {

std::optional<TString> ToSingleLineJsonString(TStringBuf json);

THashMap<TString, TString> ReadMemberTexts(TStringBuf json, TStringBuf section,
    const std::function<bool(TStringBuf)>& isSelected);

} // namespace NKikimr::NFormats
