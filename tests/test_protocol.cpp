#include "core/broker/Protocol.h"
void test_protocol_format_message_extended();

#include <cstdio>
#include <string>

extern int g_checks;
extern int g_failures;
#define CHECK(cond) do { \
    ++g_checks; \
    if (!(cond)) { ++g_failures; \
        std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); } \
} while (0)
#define CHECK_THROWS(expr) do { \
    ++g_checks; bool _threw = false; \
    try { (void)(expr); } catch (...) { _threw = true; } \
    if (!_threw) { ++g_failures; \
        std::fprintf(stderr, "FAIL %s:%d: expected throw: %s\n", \
                     __FILE__, __LINE__, #expr); } \
} while (0)

void test_protocol() {
    // --- SUBSCRIBE: happy path ------------------------------------------------
    // Ловит: парсер не заполняет topic или type.
    {
        auto c = parse_command("SUBSCRIBE news");
        CHECK(c.type == CommandType::Subscribe);
        CHECK(c.topic == "news");
        CHECK(c.payload.empty());
        CHECK(c.reply_to.empty());
    }

    // --- SUBSCRIBE: лишние пробелы схлопываются ------------------------------
    // Ловит: пробелы в начале/конце ломают парсер.
    {
        auto c = parse_command("   SUBSCRIBE    news   ");
        CHECK(c.type == CommandType::Subscribe);
        CHECK(c.topic == "news");
    }

    // --- SUBSCRIBE: ошибки ---------------------------------------------------
    { CHECK_THROWS(parse_command("SUBSCRIBE")); }       // нет аргумента
    { CHECK_THROWS(parse_command("SUBSCRIBE a b")); }   // лишний аргумент

    // --- PUBLISH: минимальный -------------------------------------------------
    {
        auto c = parse_command("PUBLISH news hello");
        CHECK(c.type == CommandType::Publish);
        CHECK(c.topic == "news");
        CHECK(c.payload == "hello");
        CHECK(c.reply_to.empty());
        CHECK(c.correlation_id.empty());
    }

    // --- PUBLISH: payload из нескольких слов ---------------------------------
    // Ловит: парсер обрезает payload по первому пробелу.
    {
        auto c = parse_command("PUBLISH news hello world foo");
        CHECK(c.payload == "hello world foo");
    }

    // --- PUBLISH: payload может содержать '=' -------------------------------
    // Ловит: парсер трактует "a=b" как ключевой аргумент. Не должен —
    // ключевые только "reply_to=" и "correlation_id=".
    {
        auto c = parse_command("PUBLISH news a=b c=d");
        CHECK(c.payload == "a=b c=d");
    }

    // --- PUBLISH: reply_to ----------------------------------------------------
    {
        auto c = parse_command("PUBLISH req ping reply_to=resp");
        CHECK(c.reply_to == "resp");
        CHECK(c.correlation_id.empty());
        CHECK(c.payload == "ping");
    }

    // --- PUBLISH: reply_to + correlation_id ----------------------------------
    // Ловит: порядок ключей фиксирован? Нет — любой порядок должен работать.
    {
        auto c = parse_command("PUBLISH req ping reply_to=resp correlation_id=abc-123");
        CHECK(c.reply_to == "resp");
        CHECK(c.correlation_id == "abc-123");
        CHECK(c.payload == "ping");
    }
    {
        auto c = parse_command("PUBLISH req ping correlation_id=abc-123 reply_to=resp");
        CHECK(c.reply_to == "resp");
        CHECK(c.correlation_id == "abc-123");
    }

    // --- PUBLISH: ошибки -----------------------------------------------------
    { CHECK_THROWS(parse_command("PUBLISH news")); }                       // нет payload
    { CHECK_THROWS(parse_command("PUBLISH news reply_to=resp")); }         // нет payload, сразу ключ
    { CHECK_THROWS(parse_command("PUBLISH news hi reply_to=")); }          // пустой reply_to
    { CHECK_THROWS(parse_command("PUBLISH news hi correlation_id=")); }    // пустой corr_id
    { CHECK_THROWS(parse_command("PUBLISH news hi reply_to=a reply_to=b"));} // дубликат
    { CHECK_THROWS(parse_command("PUBLISH news hi reply_to=a junk")); }    // мусор после ключей

    // --- ACK: happy path -----------------------------------------------------
    {
        auto c = parse_command("ACK 42");
        CHECK(c.type == CommandType::Ack);
        CHECK(c.message_id == 42);
    }
    {
        auto c = parse_command("ACK 0");
        CHECK(c.message_id == 0);
    }

    // --- ACK: ошибки ---------------------------------------------------------
    // Ловит: наивный std::stoull, который примет "42abc" как 42,
    // а "-1" как 18446744073709551615.
    { CHECK_THROWS(parse_command("ACK")); }
    { CHECK_THROWS(parse_command("ACK abc")); }
    { CHECK_THROWS(parse_command("ACK 42abc")); }
    { CHECK_THROWS(parse_command("ACK -1")); }
    { CHECK_THROWS(parse_command("ACK +1")); }
    { CHECK_THROWS(parse_command("ACK 1 2")); }

    // --- STATS ---------------------------------------------------------------
    { auto c = parse_command("STATS"); CHECK(c.type == CommandType::Stats); }
    { CHECK_THROWS(parse_command("STATS foo")); }

    // --- DISCONNECT ----------------------------------------------------------
    { auto c = parse_command("DISCONNECT"); CHECK(c.type == CommandType::Disconnect); }
    { CHECK_THROWS(parse_command("DISCONNECT foo")); }

    // --- Неизвестная / пустая команда ----------------------------------------
    { CHECK_THROWS(parse_command("")); }
    { CHECK_THROWS(parse_command("   ")); }
    { CHECK_THROWS(parse_command("FOO")); }
    // Строгая регистрозависимость — документированное поведение.
    { CHECK_THROWS(parse_command("subscribe news")); }

    // --- ProtocolError несёт code() -----------------------------------------
    // Ловит: поломку, при которой ConnectionHandler не сможет ответить
    // ERROR <code> <text> — он берёт именно e.code().
    {
        bool ok = false;
        try { parse_command("ACK abc"); }
        catch (const ProtocolError& e) {
            ok = (std::string(e.code()) == "BAD_ID");
        }
        CHECK(ok);
    }
    {
        bool ok = false;
        try { parse_command("FOO"); }
        catch (const ProtocolError& e) {
            ok = (std::string(e.code()) == "BAD_COMMAND");
        }
        CHECK(ok);
    }
    {
        bool ok = false;
        try { parse_command("SUBSCRIBE"); }
        catch (const ProtocolError& e) {
            ok = (std::string(e.code()) == "BAD_ARGS");
        }
        CHECK(ok);
    }

    // --- Форматтеры ----------------------------------------------------------
    // Ловит: лишние/недостающие пробелы, которые клиент не сможет распарсить.
    CHECK(format_ok() == "OK");
    CHECK(format_error("BAD_ARGS", "missing payload") == "ERROR BAD_ARGS missing payload");
    CHECK(format_message(7, "news", "hello") == "MESSAGE 7 news hello");
    CHECK(format_message(0, "t", "p q") == "MESSAGE 0 t p q");
    test_protocol_format_message_extended();
}

// Дополнительные проверки format_message с опциональными полями.
// Вызывается из test_protocol() в конце через функцию ниже.
void test_protocol_format_message_extended() {
    CHECK(format_message(7, "req", "ping") == "MESSAGE 7 req ping");
    CHECK(format_message(7, "req", "ping", "resp") ==
          "MESSAGE 7 req ping reply_to=resp");
    CHECK(format_message(7, "req", "ping", "", "42") ==
          "MESSAGE 7 req ping correlation_id=42");
    CHECK(format_message(7, "req", "ping", "resp", "42") ==
          "MESSAGE 7 req ping reply_to=resp correlation_id=42");
}
