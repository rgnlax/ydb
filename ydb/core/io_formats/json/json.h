#pragma once

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/json/rapidjson_helpers.h>

namespace NKikimr::NFormats {

bool ReadJsonWithFullPrecision(TStringBuf body, NJson::TJsonCallbacks& parser);
bool ReadJsonWithFullPrecision(NJson::TStringBufStreamWrapper& input, NJson::TJsonCallbacks& parser);

NJson::TJsonWriterConfig DefaultJsonWriterConfig();
NJson::TJsonReaderConfig DefaultJsonReaderConfig();

} // namespace NKikimr::NFormats
