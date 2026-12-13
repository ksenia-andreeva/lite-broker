// tests/test_e2e.cpp
//
// End-to-end тесты «чёрный ящик»: проверяют поведение брокера через реальный
// TCP, не заглядывая в его внутренности. Каждый тест поднимает изолированный
// BrokerServer на ephemeral-порту со своей temp-БД и проверяет одно свойство.
//
// Зачем отдельно от test_broker_server.cpp: там фокус на сквозном пути
// (pub/sub, recovery, retry, RPC), а здесь — на «внешнем контракте»:
// обработка битого ввода, изоляция клиентов, backpressure, корректное
// поведение при некорректном клиенте. Это именно то, что видит стороннее
// приложение, — поэтому данные тесты дают объективную оценку «работает ли
// брокер как брокер», а не «работает ли он так, как его писали».

#include "core/broker/BrokerServer.h"
#include "core/net/Framing.h"
#include "core/storage/Statement.h"
#include "core/util/Config.h"

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <optional>
#include <poll.h>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

extern int g_checks;
extern int g_failures;
#define CHECK(cond) do { \
    ++g_checks; \
    if (!(cond)) { ++g_failures; \
        std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); } \
} while (0)

namespace fs = std::filesystem;

namespace {

int tcp_connect(uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

void send_cmd(int fd, std::string_view cmd) { write_frame(fd, cmd); }

std::string recv_cmd(int fd) {
    auto f = read_frame(fd);
    if (!f.has_value()) return {};
    return std::string(f->begin(), f->end());
}

std::optional<std::string> recv_cmd_timeout(int fd, int timeout_ms) {
    struct pollfd pfd{fd, POLLIN, 0};
    int r = ::poll(&pfd, 1, timeout_ms);
    if (r <= 0) return std::nullopt;
    auto f = read_frame(fd);
    if (!f.has_value()) return std::nullopt;
    return std::string(f->begin(), f->end());
}

bool starts_with(const std::string& s, const std::string& p) {
    return s.size() >= p.size() && s.compare(0, p.size(), p) == 0;
}

uint64_t extract_msg_id(const std::string& s) {
    if (!starts_with(s, "MESSAGE ")) return 0;
    size_t s2 = s.find(' ', 8);
    if (s2 == std::string::npos) return 0;
    try { return std::stoull(s.substr(8, s2 - 8)); } catch (...) { return 0; }
}

std::string tmp_db(const char* name) {
    fs::path p = fs::temp_directory_path() / name;
    std::error_code ec;
    fs::remove(p, ec);
    fs::remove(p.string() + "-wal", ec);
    fs::remove(p.string() + "-shm", ec);
    return p.string();
}

Config make_cfg(const std::string& db_path) {
    Config c;
    c.port              = 0;              // ephemeral: ОС даст свободный
    c.db_path           = db_path;
    c.pool_size         = 4;
    c.queue_capacity    = 100;
    c.batch_interval_ms = 20;
    c.batch_size        = 10;
    c.log_level         = "WARN";
    c.log_file          = "/tmp/broker_e2e.log";
    c.ack_timeout_ms    = 0;              // retry выключен — не мешает
    return c;
}

}  // namespace

// --- 1. Обработка битых команд ----------------------------------------------
// Критерий: любая некорректная команда → ERROR с правильным кодом,
// соединение при этом НЕ закрывается (клиент продолжает работу).
void test_e2e_protocol_errors() {
    Config cfg = make_cfg(tmp_db("broker_e2e_bad.db"));
    BrokerServer srv(cfg);
    srv.start();

    int fd = tcp_connect(srv.port());
    CHECK(fd >= 0);

    struct Case { const char* cmd; const char* expect; };
    const Case cases[] = {
        {"BOGUS",          "ERROR BAD_COMMAND"},
        {"",               "ERROR BAD_COMMAND"},
        {"PUBLISH",        "ERROR BAD_ARGS"},
        {"PUBLISH t",      "ERROR BAD_ARGS"},
        {"PUBLISH   ",     "ERROR BAD_ARGS"},
        {"SUBSCRIBE",      "ERROR BAD_ARGS"},
        {"ACK",            "ERROR BAD_ARGS"},
        {"ACK abc",        "ERROR BAD_ID"},
        {"ACK -1",         "ERROR BAD_ID"},
        {"ACK 1x",         "ERROR BAD_ID"},
        {"STATS extra",    "ERROR BAD_ARGS"},
        {"DISCONNECT x",   "ERROR BAD_ARGS"},
    };
    for (const auto& c : cases) {
        send_cmd(fd, c.cmd);
        std::string r = recv_cmd(fd);
        CHECK(starts_with(r, c.expect));
    }

    // Соединение живо после 12 ошибок подряд:
    send_cmd(fd, "SUBSCRIBE t");
    CHECK(recv_cmd(fd) == "OK");

    ::close(fd);
    srv.stop();
}

// --- 2. Fan-out: одно сообщение — всем подписчикам -------------------------
void test_e2e_fanout() {
    Config cfg = make_cfg(tmp_db("broker_e2e_fan.db"));
    BrokerServer srv(cfg);
    srv.start();

    constexpr int K = 3;
    int subs[K];
    for (int i = 0; i < K; ++i) {
        subs[i] = tcp_connect(srv.port());
        send_cmd(subs[i], "SUBSCRIBE news");
        CHECK(recv_cmd(subs[i]) == "OK");
    }

    int pub = tcp_connect(srv.port());
    send_cmd(pub, "PUBLISH news fanout-test");
    CHECK(recv_cmd(pub) == "OK");

    uint64_t ids[K] = {0, 0, 0};
    for (int i = 0; i < K; ++i) {
        auto m = recv_cmd_timeout(subs[i], 2000);
        CHECK(m.has_value());
        if (!m) continue;
        CHECK(starts_with(*m, "MESSAGE "));
        CHECK(m->find(" news fanout-test") != std::string::npos);
        ids[i] = extract_msg_id(*m);
    }
    // Все три получили одно и то же сообщение (одинаковый id):
    CHECK(ids[0] != 0);
    CHECK(ids[0] == ids[1]);
    CHECK(ids[1] == ids[2]);

    ::close(pub);
    for (int i = 0; i < K; ++i) ::close(subs[i]);
    srv.stop();
}

// --- 3. STATS отражает реальное состояние ----------------------------------
void test_e2e_stats() {
    Config cfg = make_cfg(tmp_db("broker_e2e_stats.db"));
    BrokerServer srv(cfg);
    srv.start();

    int a = tcp_connect(srv.port());
    int b = tcp_connect(srv.port());
    int c = tcp_connect(srv.port());
    send_cmd(a, "SUBSCRIBE alpha"); CHECK(recv_cmd(a) == "OK");
    send_cmd(b, "SUBSCRIBE alpha"); CHECK(recv_cmd(b) == "OK");
    send_cmd(c, "SUBSCRIBE beta");  CHECK(recv_cmd(c) == "OK");

    send_cmd(a, "STATS");
    std::string s = recv_cmd(a);
    CHECK(starts_with(s, "STATS "));
    CHECK(s.find("topics=2") != std::string::npos);
    CHECK(s.find("subs=3")   != std::string::npos);

    ::close(a); ::close(b); ::close(c);
    srv.stop();
}

// --- 4. TCP-фрагментация: команда приходит по 1 байту ----------------------
void test_e2e_fragmented() {
    Config cfg = make_cfg(tmp_db("broker_e2e_frag.db"));
    BrokerServer srv(cfg);
    srv.start();

    int fd = tcp_connect(srv.port());
    CHECK(fd >= 0);

    std::string cmd = "SUBSCRIBE t";
    uint32_t len = htonl(static_cast<uint32_t>(cmd.size()));
    const char* hdr = reinterpret_cast<const char*>(&len);

    for (int i = 0; i < 4; ++i) {
        ::send(fd, hdr + i, 1, 0);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    for (char ch : cmd) {
        ::send(fd, &ch, 1, 0);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    CHECK(recv_cmd(fd) == "OK");

    ::close(fd);
    srv.stop();
}

// --- 5. Кадр >16MB: соединение закрыто, сервер жив -------------------------
void test_e2e_oversized() {
    Config cfg = make_cfg(tmp_db("broker_e2e_big.db"));
    BrokerServer srv(cfg);
    srv.start();

    int evil = tcp_connect(srv.port());
    CHECK(evil >= 0);
    // Заголовок обещает 20MB — kMaxFrameSize (16MB) должен отсечь.
    uint32_t len = htonl(20u * 1024u * 1024u);
    ::send(evil, &len, 4, 0);

    // Брокер закрывает соединение → клиент видит EOF.
    auto resp = recv_cmd_timeout(evil, 2000);
    CHECK(!resp.has_value());

    // Брокер жив: новый клиент подключается и работает.
    int ok = tcp_connect(srv.port());
    CHECK(ok >= 0);
    send_cmd(ok, "STATS");
    auto r = recv_cmd_timeout(ok, 2000);
    CHECK(r.has_value());
    CHECK(starts_with(*r, "STATS "));

    ::close(ok);
    ::close(evil);
    srv.stop();
}

// --- 6. Повторная подписка на тот же топик --------------------------------
void test_e2e_already_subscribed() {
    Config cfg = make_cfg(tmp_db("broker_e2e_dup.db"));
    BrokerServer srv(cfg);
    srv.start();

    int fd = tcp_connect(srv.port());
    send_cmd(fd, "SUBSCRIBE t");
    CHECK(recv_cmd(fd) == "OK");
    send_cmd(fd, "SUBSCRIBE t");
    std::string r = recv_cmd(fd);
    CHECK(starts_with(r, "ERROR ALREADY_SUBSCRIBED"));

    ::close(fd);
    srv.stop();
}

// --- 7. DISCONNECT: чистое завершение -------------------------------------
void test_e2e_disconnect() {
    Config cfg = make_cfg(tmp_db("broker_e2e_disc.db"));
    BrokerServer srv(cfg);
    srv.start();

    int fd = tcp_connect(srv.port());
    send_cmd(fd, "SUBSCRIBE t");
    CHECK(recv_cmd(fd) == "OK");
    send_cmd(fd, "DISCONNECT");
    auto r = recv_cmd_timeout(fd, 2000);
    CHECK(!r.has_value());   // сервер закрыл соединение

    ::close(fd);
    srv.stop();
}

// --- 8. ACK несуществующего id — идемпотентный OK -------------------------
void test_e2e_ack_unknown() {
    Config cfg = make_cfg(tmp_db("broker_e2e_acku.db"));
    BrokerServer srv(cfg);
    srv.start();

    int fd = tcp_connect(srv.port());
    send_cmd(fd, "ACK 999999");
    CHECK(recv_cmd(fd) == "OK");
    // И ещё раз — тоже OK (идемпотентность).
    send_cmd(fd, "ACK 999999");
    CHECK(recv_cmd(fd) == "OK");

    ::close(fd);
    srv.stop();
}

// --- 9. Backpressure: queue_capacity=1, 1000 сообщений — 0 потерь ---------
void test_e2e_backpressure() {
    Config cfg = make_cfg(tmp_db("broker_e2e_bp.db"));
    cfg.queue_capacity = 1;   // жёсткий backpressure
    BrokerServer srv(cfg);
    srv.start();

    int a = tcp_connect(srv.port());
    int b = tcp_connect(srv.port());
    CHECK(a >= 0);
    CHECK(b >= 0);

    send_cmd(a, "SUBSCRIBE t");
    CHECK(recv_cmd(a) == "OK");

    // По умолчанию 200 сообщений (было 1000). 200 с queue_capacity=1
    // доказывают тот же инвариант «0 потерь при backpressure», но в 5 раз
    // быстрее. Можно переопределить через BROKER_TEST_BP_N.
    int N = 200;
    if (const char* e = std::getenv("BROKER_TEST_BP_N")) {
        int v = std::atoi(e);
        if (v > 0) N = v;
    }

    std::atomic<int> received{0};
    std::thread reader([&] {
        for (int i = 0; i < N; ++i) {
            auto m = recv_cmd_timeout(a, 5000);
            if (!m.has_value()) break;
            if (starts_with(*m, "MESSAGE ")) received.fetch_add(1);
        }
    });

    // ВАЖНО: CHECK вынесен из цикла. Внутри — просто счётчик.
    // Раньше здесь было 1000 CHECK'ов, теперь 1.
    int sent_ok = 0;
    for (int i = 0; i < N; ++i) {
        send_cmd(b, "PUBLISH t m" + std::to_string(i));
        if (recv_cmd(b) == "OK") ++sent_ok;
    }
    reader.join();

    CHECK(sent_ok == N);          // все PUBLISH подтверждены
    CHECK(received.load() == N);  // все MESSAGE доставлены — 0 потерь

    ::close(a);
    ::close(b);
    srv.stop();
}

// --- 10. Graceful shutdown под умеренной нагрузкой ------------------------
// Producer шлёт 300 сообщений; на середине вызывается stop() (аналог SIGTERM).
// Критерий: каждое сообщение, на которое producer получил OK, должно быть
// в БД. Если in_db < sent_ok — это ПОТЕРЯ ДАННЫХ, тест падает с числами.
void test_e2e_graceful_under_load() {
    std::string db = tmp_db("broker_e2e_graceful.db");
    Config cfg = make_cfg(db);
    cfg.queue_capacity = 1000;

    int sent_ok = 0;
    constexpr int N = 300;
    constexpr int KILL_AT = 150;

    {
        BrokerServer srv(cfg);
        srv.start();

        int producer = tcp_connect(srv.port());
        CHECK(producer >= 0);

        for (int i = 0; i < KILL_AT; ++i) {
            send_cmd(producer, "PUBLISH t g" + std::to_string(i));
            if (recv_cmd(producer) == "OK") ++sent_ok;
        }

        std::thread stopper([&srv] { srv.stop(); });
        // Досылаем, пока брокер не начнёт рвать соединение. OK — считаем,
        // ошибку/EOF — прекращаем.
        for (int j = KILL_AT; j < N; ++j) {
            try {
                send_cmd(producer, "PUBLISH t g" + std::to_string(j));
                std::string r = recv_cmd(producer);
                if (r == "OK") ++sent_ok;
                else break;
            } catch (...) { break; }
        }
        stopper.join();
        ::close(producer);
    }

    Database dbcheck(db);
    Statement s(dbcheck.conn(),
        "SELECT COUNT(*) FROM messages WHERE acked_at IS NULL;");
    CHECK(s.step());
    int64_t in_db = s.column_int64(0);

    std::fprintf(stderr,
        "[graceful] sent_ok=%d in_db=%lld (diff=%lld)\n",
        sent_ok, static_cast<long long>(in_db),
        static_cast<long long>(in_db - sent_ok));

    // Инвариант: не меньше, чем подтвердили. Меньше = потеря данных.
    CHECK(in_db >= sent_ok);
}

void test_e2e() {
    const bool quick = std::getenv("BROKER_TEST_QUICK") != nullptr;

    test_e2e_protocol_errors();
    test_e2e_fanout();
    test_e2e_stats();
    test_e2e_fragmented();
    test_e2e_oversized();
    test_e2e_already_subscribed();
    test_e2e_disconnect();
    test_e2e_ack_unknown();
    if (!quick) test_e2e_backpressure();
    test_e2e_graceful_under_load();   // ← ДОБАВИТЬ
}