#pragma once

#include <library/cpp/json/json_value.h>
#include <library/cpp/json/json_writer.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>

#include <functional>

namespace NKikimr::NFormats {

class TRawJsonValues {
public:
    void Set(const NJson::TJsonValue& node, TStringBuf json);
    bool TryWrite(NJson::TJsonWriter& writer, const NJson::TJsonValue& node) const;

    static THashMap<TString, TString> Read(TStringBuf json, TStringBuf section,
        const std::function<bool(TStringBuf)>& isRaw);

private:
    THashMap<const NJson::TJsonValue*, TString> Values;
};

} // namespace NKikimr::NFormats
