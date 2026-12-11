#pragma once

#include <ydb/core/io_formats/json/json.h>

#include <library/cpp/json/json_value.h>
#include <library/cpp/json/json_writer.h>

#include <util/generic/hash.h>
#include <util/generic/yexception.h>

namespace NKikimr::NDataShard {

class TRawJsonValues {
public:
    void Set(const NJson::TJsonValue& node, TStringBuf json) {
        auto compact = NFormats::CompactJson(json);
        Y_ENSURE(compact, "Invalid Json column in change record");
        Values[&node] = std::move(*compact);
    }

    bool TryWrite(NJson::TJsonWriter& writer, const NJson::TJsonValue& node) const {
        const auto* json = Values.FindPtr(&node);
        if (!json) {
            return false;
        }

        writer.UnsafeWrite(*json);
        return true;
    }

private:
    THashMap<const NJson::TJsonValue*, TString> Values;
};

} // namespace NKikimr::NDataShard
