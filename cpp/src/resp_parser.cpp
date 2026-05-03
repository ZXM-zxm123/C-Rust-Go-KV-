#include "resp_parser.h"
#include <cstring>

RespParser::RespParser() : pos_(nullptr), end_(nullptr) {}
RespParser::~RespParser() {}

bool RespParser::parse(const char* data, size_t len, std::vector<std::unique_ptr<RespValue>>& results) {
    pos_ = data;
    end_ = data + len;
    
    while (pos_ < end_) {
        std::unique_ptr<RespValue> value;
        if (!parse_value(value)) {
            return false;
        }
        results.push_back(std::move(value));
    }
    
    return true;
}

bool RespParser::parse_value(std::unique_ptr<RespValue>& value) {
    if (pos_ >= end_) return false;
    
    char type = *pos_;
    pos_++;
    
    value = std::make_unique<RespValue>();
    
    switch (type) {
        case '+': return parse_simple_string(value);
        case '-': return parse_error(value);
        case ':': return parse_integer(value);
        case '$': return parse_bulk_string(value);
        case '*': return parse_array(value);
        default: return false;
    }
}

bool RespParser::parse_simple_string(std::unique_ptr<RespValue>& value) {
    std::string line;
    if (!read_line(line)) return false;
    value->type = RespType::SIMPLE_STRING;
    value->str_value = line;
    return true;
}

bool RespParser::parse_error(std::unique_ptr<RespValue>& value) {
    std::string line;
    if (!read_line(line)) return false;
    value->type = RespType::ERROR;
    value->str_value = line;
    return true;
}

bool RespParser::parse_integer(std::unique_ptr<RespValue>& value) {
    std::string line;
    if (!read_line(line)) return false;
    try {
        value->int_value = std::stoll(line);
    } catch (...) {
        return false;
    }
    value->type = RespType::INTEGER;
    return true;
}

bool RespParser::parse_bulk_string(std::unique_ptr<RespValue>& value) {
    std::string len_str;
    if (!read_line(len_str)) return false;
    
    int64_t len;
    try {
        len = std::stoll(len_str);
    } catch (...) {
        return false;
    }
    
    if (len == -1) {
        value->type = RespType::NULL_VALUE;
        return true;
    }
    
    if (pos_ + len + 2 > end_) return false;
    
    value->str_value.assign(pos_, len);
    pos_ += len;
    skip_crlf();
    
    value->type = RespType::BULK_STRING;
    return true;
}

bool RespParser::parse_array(std::unique_ptr<RespValue>& value) {
    std::string len_str;
    if (!read_line(len_str)) return false;
    
    int64_t len;
    try {
        len = std::stoll(len_str);
    } catch (...) {
        return false;
    }
    
    if (len == -1) {
        value->type = RespType::NULL_VALUE;
        return true;
    }
    
    value->type = RespType::ARRAY;
    value->array_value.reserve(static_cast<size_t>(len));
    
    for (int64_t i = 0; i < len; ++i) {
        std::unique_ptr<RespValue> item;
        if (!parse_value(item)) return false;
        value->array_value.push_back(std::move(item));
    }
    
    return true;
}

bool RespParser::read_line(std::string& line) {
    while (pos_ < end_ && *pos_ != '\r') {
        line += *pos_;
        pos_++;
    }
    return skip_crlf();
}

bool RespParser::skip_crlf() {
    if (pos_ + 1 >= end_) return false;
    if (*pos_ != '\r' || *(pos_ + 1) != '\n') return false;
    pos_ += 2;
    return true;
}

std::string serialize_simple_string(const std::string& s) {
    return "+" + s + "\r\n";
}

std::string serialize_bulk_string(const std::string& s) {
    return "$" + std::to_string(s.size()) + "\r\n" + s + "\r\n";
}

std::string serialize_error(const std::string& msg) {
    return "-" + msg + "\r\n";
}

std::string serialize_integer(int64_t value) {
    return ":" + std::to_string(value) + "\r\n";
}

std::string serialize_resp(const RespValue& value) {
    switch (value.type) {
        case RespType::SIMPLE_STRING:
            return serialize_simple_string(value.str_value);
        case RespType::BULK_STRING:
            return serialize_bulk_string(value.str_value);
        case RespType::ERROR:
            return serialize_error(value.str_value);
        case RespType::INTEGER:
            return serialize_integer(value.int_value);
        case RespType::ARRAY: {
            std::string result = "*" + std::to_string(value.array_value.size()) + "\r\n";
            for (const auto& item : value.array_value) {
                result += serialize_resp(*item);
            }
            return result;
        }
        default:
            return "$-1\r\n";
    }
}