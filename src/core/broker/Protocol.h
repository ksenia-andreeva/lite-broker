#pragma once

// Protocol — парсер клиентских команд и форматтеры ответов брокера.
//
// Команды: SUBSCRIBE, PUBLISH [reply_to= correlation_id=], ACK, STATS, DISCONNECT.
// Ответы:  OK, ERROR <code> <text>, MESSAGE <id> <topic> <payload>
//          [reply_to=<topic>] [correlation_id=<id>]

#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

enum class CommandType { Subscribe, Publish, Ack, Stats, Disconnect };

struct Command {
    CommandType type;
    std::string topic;
    std::string payload;
    std::string reply_to;
    std::string correlation_id;
    uint64_t    message_id = 0;
};

class ProtocolError : public std::runtime_error {
public:
    ProtocolError(std::string code, std::string what)
        : std::runtime_error(std::move(what)), code_(std::move(code)) {}
    const std::string& code() const noexcept { return code_; }
private:
    std::string code_;
};

Command parse_command(std::string_view line);

std::string format_ok();
std::string format_error(const std::string& code, const std::string& text);

// reply_to и correlation_id — опциональны. Пустая строка → не добавляются.
std::string format_message(uint64_t id,
                           const std::string& topic,
                           const std::string& payload,
                           const std::string& reply_to = "",
                           const std::string& correlation_id = "");
