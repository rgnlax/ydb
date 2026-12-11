#pragma once

#include <ydb/core/io_formats/json/json.h>
#include <ydb/core/scheme/scheme_tablecell.h>

#include <library/cpp/json/json_value.h>
#include <library/cpp/json/json_writer.h>

#include <util/generic/hash.h>
#include <util/generic/yexception.h>

namespace NKikimr::NDataShard {

class TRawJsonValues {
public:
    void Set(const NJson::TJsonValue& node, const TCell& cell) {
        NJson::TJsonCallbacks validator;
        Y_ENSURE(NFormats::ReadJsonWithFullPrecision(cell.AsBuf(), validator), "Invalid Json column in change record");
        Values[&node] = cell;
    }

    bool TryWrite(NJson::TJsonWriter& writer, const NJson::TJsonValue& node) const {
        const auto* cell = Values.FindPtr(&node);
        if (!cell) {
            return false;
        }

        writer.UnsafeWrite(cell->AsBuf());
        return true;
    }

private:
    THashMap<const NJson::TJsonValue*, TCell> Values;
};

} // namespace NKikimr::NDataShard
