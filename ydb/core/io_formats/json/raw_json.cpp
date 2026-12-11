#include "raw_json.h"

#include <contrib/libs/rapidjson/include/rapidjson/reader.h>
#include <contrib/libs/rapidjson/include/rapidjson/stringbuffer.h>
#include <contrib/libs/rapidjson/include/rapidjson/writer.h>
#include <library/cpp/json/rapidjson_helpers.h>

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

class TMemberExtractor: public rapidjson::BaseReaderHandler<rapidjson::UTF8<>, TMemberExtractor> {
public:
    TMemberExtractor(const NJson::TStringBufStreamWrapper& input, TStringBuf section, TStringBuf member)
        : Input(input)
        , Section(section)
        , Member(member)
    {
    }

    bool Default() {
        return OnValueEnd();
    }

    bool Key(const char* value, rapidjson::SizeType length, bool) {
        const TStringBuf key(value, length);
        if (Depth == 1) {
            InSection = key == Section;
        } else if (Depth == 2 && InSection && key == Member) {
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

    std::optional<TString> Text;

private:
    bool OnValueEnd() {
        if (Begin && Depth == 2) {
            const auto text = Input.Data.SubStr(*Begin, Input.Tell() - *Begin);
            Text = TString(text.Tail(text.find_first_not_of(" \t\n\r:")));
            Begin.reset();
        }
        return true;
    }

    const NJson::TStringBufStreamWrapper& Input;
    const TStringBuf Section;
    const TStringBuf Member;
    size_t Depth = 0;
    bool InSection = false;
    std::optional<size_t> Begin;
};

} // namespace

std::optional<TString> CompactRawJsonString(TStringBuf json) {
    NJson::TStringBufStreamWrapper input(json);
    rapidjson::StringBuffer output;
    TCompactWriter writer(output);
    rapidjson::Reader reader;
    if (!reader.Parse<ParseFlags>(input, writer)) {
        return std::nullopt;
    }

    return TString(output.GetString(), output.GetSize());
}

std::optional<TString> ExtractRawJsonString(TStringBuf json, TStringBuf section, TStringBuf member) {
    NJson::TStringBufStreamWrapper input(json);
    TMemberExtractor extractor(input, section, member);
    rapidjson::Reader reader;
    if (!reader.Parse<ParseFlags>(input, extractor)) {
        return std::nullopt;
    }

    return std::move(extractor.Text);
}

} // namespace NKikimr::NFormats
