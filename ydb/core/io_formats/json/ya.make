LIBRARY()

SRCS(
    json.cpp
    raw_json.cpp
)

PEERDIR(
    contrib/libs/rapidjson
    library/cpp/json
)

END()
