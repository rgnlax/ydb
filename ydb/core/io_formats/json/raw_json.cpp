#include "raw_json.h"

#include <contrib/libs/rapidjson/include/rapidjson/reader.h>
#include <contrib/libs/rapidjson/include/rapidjson/stringbuffer.h>
#include <contrib/libs/rapidjson/include/rapidjson/writer.h>
#include <library/cpp/json/rapidjson_helpers.h>

#include <util/generic/yexception.h>

namespace NKikimr::NFormats {

namespace {

constexpr auto ParseFlags = rapidjson::kParseValidateEncodingFlag | rapidjson::kParseNumbersAsStringsFlag;

class TCompactWriter: public rapidjson::Writer<rapidjson::StringBuffer> {
public:
    using rapidjson::Writer<rapidjson::StringBuffer>::Writer;

    bool RawNumber(const char* value, rapidjson::SizeType length, bool) {
        return RawValue(value, length, rapidjson::kNumberType);
    }
};

class TMemberTextReader: public rapidjson::BaseReaderHandler<rapidjson::UTF8<>, TMemberTextReader> {
public:
    TMemberTextReader(const NJson::TStringBufStreamWrapper& input, TStringBuf section,
            const std::function<bool(TStringBuf)>& isSelected)
        : Input(input)
        , Section(section)
        , IsSelected(isSelected)
    {
    }

    bool Default() {
        return OnValueEnd();
    }

    bool Key(const char* value, rapidjson::SizeType length, bool) {
        const TStringBuf key(value, length);
        if (Depth == 1) {
            InSection = key == Section;
        } else if (Depth == 2 && InSection && IsSelected(key)) {
            Name = TString(key);
            Begin = Input.Tell();
        }
        return true;
    }

    bool StartObject() {
        ++Depth;
        return true;
    }

    bool EndObject(rapidjson::SizeType) {
        --Depth;
        return OnValueEnd();
    }

    bool StartArray() {
        ++Depth;
        return true;
    }

    bool EndArray(rapidjson::SizeType) {
        --Depth;
        return OnValueEnd();
    }

    THashMap<TString, TString> TextsByName;

private:
    bool OnValueEnd() {
        if (Begin && Depth == 2) {
            const auto text = Input.Data.SubStr(*Begin, Input.Tell() - *Begin);
            TextsByName[Name] = TString(text.Tail(text.find_first_not_of(" \t\n\r:")));
            Begin.reset();
        }
        return true;
    }

    const NJson::TStringBufStreamWrapper& Input;
    const TStringBuf Section;
    const std::function<bool(TStringBuf)>& IsSelected;
    size_t Depth = 0;
    bool InSection = false;
    TString Name;
    std::optional<size_t> Begin;
};

} // namespace

std::optional<TString> ToSingleLineJsonString(TStringBuf json) {
    NJson::TStringBufStreamWrapper input(json);
    rapidjson::StringBuffer output;
    TCompactWriter writer(output);
    rapidjson::Reader reader;
    if (!reader.Parse<ParseFlags>(input, writer)) {
        return std::nullopt;
    }

    return TString(output.GetString(), output.GetSize());
}

THashMap<TString, TString> ReadMemberTexts(TStringBuf json, TStringBuf section,
    const std::function<bool(TStringBuf)>& isSelected)
{
    NJson::TStringBufStreamWrapper input(json);
    TMemberTextReader handler(input, section, isSelected);
    rapidjson::Reader reader;
    Y_ENSURE(reader.Parse<ParseFlags>(input, handler), "Invalid Json message");
    return std::move(handler.TextsByName);
}

} // namespace NKikimr::NFormats
