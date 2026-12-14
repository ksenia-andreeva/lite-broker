// Protocol (.h/.cpp) — парсер текстовых команд клиента и форматтеры ответов брокера.
//
// Назначение: разбирает команды протокола в структуру Command и формирует ответы
// брокера (OK, ERROR, MESSAGE с опциональными reply_to и correlation_id).
//
// Особенности реализации (.cpp): строковые токены выделяются как string_view для
// минимизации копирований; ключевые аргументы PUBLISH ищутся с позиции первого
// токена reply_to=/correlation_id=, всё до него считается payload; parse_uint64
// запрещает знаки и хвостовые символы; ошибки везде однотипно бросают ProtocolError.

#include "core/broker/Protocol.h"
#include <cctype>
#include <vector>

namespace {
std::vector<std::string_view> split_tokens(std::string_view s) { // разбивает строку по пробельным символам на срезы
    std::vector<std::string_view> tokens;
    size_t i = 0;
    while (i < s.size()) {
        while (i < s.size() && std::isspace(static_cast<unsigned char>(s[i]))) ++i; // пропускает ведущие пробелы
        if (i >= s.size()) break; // достигнут конец строки
        size_t j = i;
        while (j < s.size() && !std::isspace(static_cast<unsigned char>(s[j]))) ++j; // находит конец токена
        tokens.push_back(s.substr(i, j - i)); // сохраняет срез без копирования
        i = j; // переходит к следующему токену
    }
    return tokens;
}

bool starts_with(std::string_view s, std::string_view prefix) { // проверяет префикс без создания std::string
    return s.size() >= prefix.size() && s.compare(0, prefix.size(), prefix) == 0;
}

uint64_t parse_uint64(std::string_view s, const std::string& field) { // строгий разбор беззнакового 64-битного целого
    if (s.empty()) throw ProtocolError("BAD_ID", field + ": empty"); // пустая строка — ошибка
    if (s[0] == '-' || s[0] == '+') throw ProtocolError("BAD_ID", field + ": sign not allowed"); // запрещает знак (stoull принял бы -1 как переполнение)
    try {
        size_t pos = 0;
        unsigned long long v = std::stoull(std::string(s), &pos); // парсит число
        if (pos != s.size()) throw ProtocolError("BAD_ID", field + ": trailing chars: '" + std::string(s) + "'"); // отклоняет мусор после цифр
        return static_cast<uint64_t>(v);
    } catch (const ProtocolError&) {
        throw; // пробрасывает собственную ошибку формата
    } catch (const std::exception&) {
        throw ProtocolError("BAD_ID", field + ": not a number: '" + std::string(s) + "'"); // переводит ошибку stoull в протокольную
    }
}
}  // namespace

Command parse_command(std::string_view line) { // разбирает одну команду протокола
    auto tokens = split_tokens(line); // разбивает вход на токены
    if (tokens.empty()) throw ProtocolError("BAD_COMMAND", "empty command"); // пустая строка не является командой
    const std::string verb(tokens[0]); // первый токен — имя команды
    Command cmd{}; // результат с дефолтными значениями
    if (verb == "SUBSCRIBE") { // обработка SUBSCRIBE <topic>
        if (tokens.size() != 2) throw ProtocolError("BAD_ARGS", "SUBSCRIBE: expected 1 argument"); // ровно один аргумент
        if (tokens[1].empty()) throw ProtocolError("BAD_TOPIC", "empty topic"); // пустой топик запрещён
        cmd.type  = CommandType::Subscribe; // тип команды
        cmd.topic = std::string(tokens[1]); // имя топика
    } else if (verb == "PUBLISH") { // обработка PUBLISH <topic> <payload> [reply_to= correlation_id=]
        if (tokens.size() < 3) throw ProtocolError("BAD_ARGS", "PUBLISH: expected <topic> <payload>"); // минимум топик и payload
        cmd.type  = CommandType::Publish; // тип команды
        cmd.topic = std::string(tokens[1]); // топик
        if (cmd.topic.empty()) throw ProtocolError("BAD_TOPIC", "empty topic"); // пустой топик запрещён
        size_t keyword_start = tokens.size(); // позиция начала ключевых аргументов (по умолчанию — конец)
        for (size_t i = 2; i < tokens.size(); ++i) { // ищет первый ключевой аргумент
            if (starts_with(tokens[i], "reply_to=") || starts_with(tokens[i], "correlation_id=")) { // если токен начинается с ключа
                keyword_start = i; // фиксирует границу payload и ключей
                break;
            }
        }
        std::string payload;
        for (size_t i = 2; i < keyword_start; ++i) { // склеивает все токены payload обратно через пробел
            if (!payload.empty()) payload += ' '; // разделитель между словами
            payload.append(tokens[i].data(), tokens[i].size()); // добавляет слово в payload
        }
        if (payload.empty()) throw ProtocolError("BAD_ARGS", "PUBLISH: empty payload"); // пустой payload недопустим
        cmd.payload = std::move(payload); // сохраняет итоговый payload
        for (size_t i = keyword_start; i < tokens.size(); ++i) { // разбирает ключевые аргументы после payload
            std::string_view t = tokens[i];
            if (starts_with(t, "reply_to=")) { // обработка reply_to=
                if (!cmd.reply_to.empty()) throw ProtocolError("BAD_ARGS", "PUBLISH: duplicate reply_to"); // дубликат запрещён
                cmd.reply_to = std::string(t.substr(9)); // отрезает префикс "reply_to=" (длина 9)
                if (cmd.reply_to.empty()) throw ProtocolError("BAD_ARGS", "PUBLISH: empty reply_to"); // пустое значение запрещено
            } else if (starts_with(t, "correlation_id=")) { // обработка correlation_id=
                if (!cmd.correlation_id.empty()) throw ProtocolError("BAD_ARGS", "PUBLISH: duplicate correlation_id"); // дубликат запрещён
                cmd.correlation_id = std::string(t.substr(15)); // отрезает префикс "correlation_id=" (длина 15)
                if (cmd.correlation_id.empty()) throw ProtocolError("BAD_ARGS", "PUBLISH: empty correlation_id"); // пустое значение запрещено
            } else {
                throw ProtocolError("BAD_ARGS", "PUBLISH: unexpected token after keywords: '" + std::string(t) + "'"); // лишний токен после ключей
            }
        }
    } else if (verb == "ACK") { // обработка ACK <message_id>
        if (tokens.size() != 2) throw ProtocolError("BAD_ARGS", "ACK: expected 1 argument"); // ровно один аргумент
        cmd.type       = CommandType::Ack; // тип команды
        cmd.message_id = parse_uint64(tokens[1], "ACK"); // строгий разбор ID сообщения
    } else if (verb == "STATS") { // обработка STATS
        if (tokens.size() != 1) throw ProtocolError("BAD_ARGS", "STATS: takes no arguments"); // аргументы не допускаются
        cmd.type = CommandType::Stats; // тип команды
    } else if (verb == "DISCONNECT") { // обработка DISCONNECT
        if (tokens.size() != 1) throw ProtocolError("BAD_ARGS", "DISCONNECT: takes no arguments"); // аргументы не допускаются
        cmd.type = CommandType::Disconnect; // тип команды
    } else {
        throw ProtocolError("BAD_COMMAND", "unknown command: '" + verb + "'"); // неизвестная команда
    }
    return cmd; // возвращает разобранную команду
}

std::string format_ok() { return "OK"; } // формирует ответ OK

std::string format_error(const std::string& code, const std::string& text) { // формирует ответ ERROR <code> <text>
    return "ERROR " + code + " " + text;
}

std::string format_message(uint64_t id, const std::string& topic, const std::string& payload, // формирует кадр MESSAGE
                           const std::string& reply_to, const std::string& correlation_id) {
    std::string s = "MESSAGE " + std::to_string(id) + ' ' + topic + ' ' + payload; // обязательная часть кадра
    if (!reply_to.empty()) s += " reply_to=" + reply_to; // добавляет reply_to, если задан
    if (!correlation_id.empty()) s += " correlation_id=" + correlation_id; // добавляет correlation_id, если задан
    return s; // возвращает готовую строку кадра
}