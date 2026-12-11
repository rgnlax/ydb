#pragma once

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>

#include <optional>
#include <utility>

namespace NKikimr::NFormats {

class TJsonParserWithRawValues: public NJson::TParserCallbacks {
public:
    using NJson::TParserCallbacks::TParserCallbacks;

    bool TakeNextValueAsText() {
        return std::exchange(NextValueAsText, false);
    }

protected:
    void ReadNextValueAsText() {
        NextValueAsText = true;
    }

private:
    bool NextValueAsText = false;
};

bool ReadJsonWithFullPrecision(TStringBuf body, NJson::TJsonCallbacks& parser);
bool ReadJsonWithRawValues(TStringBuf body, TJsonParserWithRawValues& parser);

std::optional<TString> CompactRawJsonString(TStringBuf json);

NJson::TJsonWriterConfig DefaultJsonWriterConfig();
NJson::TJsonReaderConfig DefaultJsonReaderConfig();

} // namespace NKikimr::NFormats
