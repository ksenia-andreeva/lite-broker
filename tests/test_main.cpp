// Мини-фреймворк для тестов. Без GoogleTest: для ~30 проверок он не нужен.
// CHECK(cond) — считает проверки, печатает "FAIL file:line: cond" при провале.
// CHECK_THROWS(expr) — проверяет, что выражение бросает исключение.
// main() вызывает test_xxx() из разных .cpp и возвращает 0 только если
// все проверки прошли. ctest ориентируется на exit code, не на текст.

#include <cstdio>
#include <string>

int g_checks   = 0;
int g_failures = 0;

#define CHECK(cond) do { \
    ++g_checks; \
    if (!(cond)) { \
        ++g_failures; \
        std::fprintf(stderr, "FAIL %s:%d: %s\n", \
                     __FILE__, __LINE__, #cond); \
    } \
} while (0)

#define CHECK_THROWS(expr) do { \
    ++g_checks; \
    bool _threw = false; \
    try { (void)(expr); } \
    catch (...) { _threw = true; } \
    if (!_threw) { \
        ++g_failures; \
        std::fprintf(stderr, "FAIL %s:%d: expected throw: %s\n", \
                     __FILE__, __LINE__, #expr); \
    } \
} while (0)

// Forward-декларации: тела в отдельных файлах. Добавляем по мере фаз.
void test_config();
void test_logger();
void test_queue();
void test_pool();
void test_socket();
void test_framing();
void test_tcp_server();
void test_protocol();
void test_topic_registry();
void test_connection_handler();
void test_database();
void test_persistence();
void test_broker_server();
void test_pending_buffer();
void test_recovery();
void test_delivery_tracker();
void test_retry();
void test_request_reply();
void test_e2e();

int main() {
    test_config();
    test_logger();
    test_queue();
    test_pool();
    test_socket();
    test_framing();
    test_tcp_server();
    test_protocol();
    test_topic_registry();
    test_connection_handler();
    test_database();
    test_persistence();
    test_broker_server();
    test_pending_buffer();
    test_recovery();
    test_delivery_tracker();
    test_retry();
    test_request_reply();
    test_e2e();
    std::printf("%d checks, %d failures\n", g_checks, g_failures);
    return g_failures == 0 ? 0 : 1;
}
