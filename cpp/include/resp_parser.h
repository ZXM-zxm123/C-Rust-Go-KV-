#pragma once

#include <string>
#include <vector>
#include <memory>

enum class RespType {
    SIMPLE_STRING,
    ERROR,
    INTEGER,
    BULK_STRING,
    ARRAY,
    NULL_VALUE
};

struct RespValue {
    RespType type;
    std::string str_value;
    int64_t int_value;
    std::vector<std::unique_ptr<RespValue>> array_value;
    
    RespValue() : type(RespType::NULL_VALUE), int_value(0) {}
};

class RespParser {
public:
    RespParser();
    ~RespParser();
    
    bool parse(const char* data, size_t len, std::vector<std::unique_ptr<RespValue>>& results);
    
private:
    const char* pos_;
    const char* end_;
    
    bool parse_value(std::unique_ptr<RespValue>& value);
    bool parse_simple_string(std::unique_ptr<RespValue>& value);
    bool parse_error(std::unique_ptr<RespValue>& value);
    bool parse_integer(std::unique_ptr<RespValue>& value);
    bool parse_bulk_string(std::unique_ptr<RespValue>& value);
    bool parse_array(std::unique_ptr<RespValue>& value);
    bool read_line(std::string& line);
    bool skip_crlf();
};

std::string serialize_resp(const RespValue& value);
std::string serialize_simple_string(const std::string& s);
std::string serialize_bulk_string(const std::string& s);
std::string serialize_error(const std::string& msg);
std::string serialize_integer(int64_t value);