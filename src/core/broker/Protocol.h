// Protocol (.h/.cpp) — парсер текстовых команд клиента и форматтеры ответов брокера.
//
// Назначение: преобразует входящую строку (SUBSCRIBE, PUBLISH с опциональными reply_to
// и correlation_id, ACK, STATS, DISCONNECT) в структуру Command, а также формирует
// ответные кадры OK, ERROR <code> <text> и MESSAGE с опциональными полями RPC.
//
// Особенности реализации (.h/.cpp): разбор основан на std::string_view без лишних копий
// (split_tokens возвращает срезы строки); ProtocolError наследует std::runtime_error и
// несёт машиночитаемый код ошибки (BAD_COMMAND, BAD_ARGS, BAD_TOPIC, BAD_ID);
// parse_uint64 отклоняет знаки и лишние символы (проверка pos == s.size()).

#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

enum class CommandType { Subscribe, Publish, Ack, Stats, Disconnect }; // типы поддерживаемых команд

struct Command { // результат разбора одной команды
    CommandType type; // тип команды
    std::string topic; // топик (для SUBSCRIBE/PUBLISH)
    std::string payload; // тело сообщения (для PUBLISH)
    std::string reply_to; // топик ответа (для PUBLISH, опционально)
    std::string correlation_id; // идентификатор запроса (для PUBLISH, опционально)
    uint64_t    message_id = 0; // ID сообщения (для ACK)
};

class ProtocolError : public std::runtime_error { // исключение с кодом ошибки протокола
public:
    ProtocolError(std::string code, std::string what) // конструктор с кодом и текстом ошибки
        : std::runtime_error(std::move(what)), code_(std::move(code)) {} // сохраняет текст в базовом классе, код — в поле
    const std::string& code() const noexcept { return code_; } // возвращает код ошибки без исключений
private:
    std::string code_; // строковый код ошибки для ответа ERROR <code> <text>
};

Command parse_command(std::string_view line); // парсит строку команды, бросает ProtocolError при ошибке
std::string format_ok(); // форматирует ответ OK
std::string format_error(const std::string& code, const std::string& text); // форматирует ответ ERROR <code> <text>
std::string format_message(uint64_t id, const std::string& topic, const std::string& payload, // форматирует кадр MESSAGE
    const std::string& reply_to = "", const std::string& correlation_id = ""); // опциональные поля RPC не добавляются при пустой строке