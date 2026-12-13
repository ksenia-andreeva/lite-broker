#include "core/broker/BrokerServer.h"
#include "core/net/Framing.h"
#include "core/storage/Statement.h"
#include "core/util/Config.h"

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <poll.h>
#include <optional>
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

bool starts_with(const std::string& s, const std::string& p) {
    return s.size() >= p.size() && s.compare(0, p.size(), p) == 0;
}

std::string tmp_db(const char* name) {
    fs::path p = fs::temp_directory_path() / name;
    std::error_code ec;
    fs::remove(p, ec);
    return p.string();
}

Config make_cfg(const std::string& db_path) {
    Config c;
    c.port              = 0;
    c.db_path           = db_path;
    c.pool_size         = 2;
    c.queue_capacity    = 100;
    c.batch_interval_ms = 20;
    c.batch_size        = 10;
    c.log_level         = "WARN";
    c.log_file          = "/tmp/broker_test_bs.log";
    c.ack_timeout_ms    = 0;  // retry off by default; test_retry overrides
    return c;
}

std::optional<std::string> recv_cmd_timeout(int fd, int timeout_ms) {
    struct pollfd pfd{fd, POLLIN, 0};
    int r = ::poll(&pfd, 1, timeout_ms);
    if (r <= 0) return std::nullopt;
    auto f = read_frame(fd);
    if (!f.has_value()) return std::nullopt;
    return std::string(f->begin(), f->end());
}

uint64_t extract_msg_id(const std::string& s) {
    if (!starts_with(s, "MESSAGE ")) return 0;
    size_t s2 = s.find(' ', 8);
    if (s2 == std::string::npos) return 0;
    try { return std::stoull(s.substr(8, s2 - 8)); } catch (...) { return 0; }
}

}  // namespace

void test_broker_server() {
    // --- end-to-end pub/sub через MessageQueue+dispatcher -------------------
    {
        Config cfg = make_cfg(tmp_db("broker_test_bs_e2e.db"));
        BrokerServer srv(cfg);
        srv.start();

        int a = tcp_connect(srv.port());
        int b = tcp_connect(srv.port());
        CHECK(a >= 0);
        CHECK(b >= 0);

        send_cmd(a, "SUBSCRIBE news");
        CHECK(recv_cmd(a) == "OK");

        send_cmd(b, "PUBLISH news hello-bs");
        CHECK(recv_cmd(b) == "OK");

        std::string msg = recv_cmd(a);
        CHECK(starts_with(msg, "MESSAGE "));
        CHECK(msg.find(" news hello-bs") != std::string::npos);

        ::close(a);
        ::close(b);
        srv.stop();
    }

    // --- stop() идемпотентен ------------------------------------------------
    {
        Config cfg = make_cfg(tmp_db("broker_test_bs_idem.db"));
        BrokerServer srv(cfg);
        srv.start();
        srv.stop();
        srv.stop();
        ++g_checks;
    }

    // --- stop() без start() --------------------------------------------------
    {
        Config cfg = make_cfg(tmp_db("broker_test_bs_nostart.db"));
        BrokerServer srv(cfg);
        srv.stop();
        ++g_checks;
    }

    // --- данные переживают stop (persistence через dispatcher) --------------
    {
        std::string db_path = tmp_db("broker_test_bs_persist.db");
        Config cfg = make_cfg(db_path);
        {
            BrokerServer srv(cfg);
            srv.start();
            int b = tcp_connect(srv.port());
            CHECK(b >= 0);
            send_cmd(b, "PUBLISH t persist-me");
            CHECK(recv_cmd(b) == "OK");
            ::close(b);
            srv.stop();
        }
        {
            Database db(db_path);
            Statement s(db.conn(), "SELECT payload FROM messages;");
            CHECK(s.step());
            CHECK(s.column_text(0) == "persist-me");
        }
    }

    // --- много сообщений через очередь: все доставлены ----------------------
    {
        Config cfg = make_cfg(tmp_db("broker_test_bs_many.db"));
        BrokerServer srv(cfg);
        srv.start();

        int a = tcp_connect(srv.port());
        int b = tcp_connect(srv.port());
        CHECK(a >= 0);
        CHECK(b >= 0);

        send_cmd(a, "SUBSCRIBE t");
        CHECK(recv_cmd(a) == "OK");

        constexpr int N = 50;
        for (int i = 0; i < N; ++i) {
            send_cmd(b, "PUBLISH t m" + std::to_string(i));
            CHECK(recv_cmd(b) == "OK");
        }
        for (int i = 0; i < N; ++i) {
            std::string msg = recv_cmd(a);
            CHECK(starts_with(msg, "MESSAGE "));
            std::string expected = "t m" + std::to_string(i);
            CHECK(msg.find(expected) != std::string::npos);
        }

        ::close(a);
        ::close(b);
        srv.stop();
    }
}

void test_recovery() {
    std::string db = tmp_db("broker_test_bs_recovery.db");
    Config cfg = make_cfg(db);

    // --- Фаза 1: PUBLISH без ACK → stop -----------------------------------
    {
        BrokerServer srv(cfg);
        srv.start();
        int a = tcp_connect(srv.port());
        int b = tcp_connect(srv.port());
        CHECK(a >= 0);
        CHECK(b >= 0);

        send_cmd(a, "SUBSCRIBE news");
        CHECK(recv_cmd(a) == "OK");

        send_cmd(b, "PUBLISH news recovered-msg");
        CHECK(recv_cmd(b) == "OK");

        std::string msg = recv_cmd(a);
        CHECK(starts_with(msg, "MESSAGE "));
        CHECK(msg.find("recovered-msg") != std::string::npos);

        ::close(a);
        ::close(b);
        srv.stop();
    }

    // --- Фаза 2: restart → SUBSCRIBE → pending → ACK → stop ---------------
    uint64_t id = 0;
    {
        BrokerServer srv(cfg);
        srv.start();
        int a = tcp_connect(srv.port());
        CHECK(a >= 0);

        send_cmd(a, "SUBSCRIBE news");
        CHECK(recv_cmd(a) == "OK");

        std::string msg = recv_cmd(a);
        CHECK(starts_with(msg, "MESSAGE "));
        CHECK(msg.find("recovered-msg") != std::string::npos);

        size_t s1 = msg.find(' ');
        size_t s2 = msg.find(' ', s1 + 1);
        CHECK(s1 != std::string::npos);
        CHECK(s2 != std::string::npos);
        id = std::stoull(msg.substr(s1 + 1, s2 - s1 - 1));
        CHECK(id > 0);

        send_cmd(a, "ACK " + std::to_string(id));
        CHECK(recv_cmd(a) == "OK");

        ::close(a);
        srv.stop();
    }

    // --- Фаза 3: restart → SUBSCRIBE → pending НЕТ (acked) ----------------
    {
        BrokerServer srv(cfg);
        srv.start();
        int a = tcp_connect(srv.port());
        CHECK(a >= 0);

        send_cmd(a, "SUBSCRIBE news");
        CHECK(recv_cmd(a) == "OK");

        send_cmd(a, "STATS");
        std::string r = recv_cmd(a);
        CHECK(starts_with(r, "STATS "));

        ::close(a);
        srv.stop();
    }
}

void test_retry() {
    Config cfg = make_cfg(tmp_db("broker_test_bs_retry.db"));
    cfg.ack_timeout_ms = 200;

    BrokerServer srv(cfg);
    srv.start();

    int a = tcp_connect(srv.port());
    int b = tcp_connect(srv.port());
    CHECK(a >= 0);
    CHECK(b >= 0);

    send_cmd(a, "SUBSCRIBE t");
    CHECK(recv_cmd(a) == "OK");

    send_cmd(b, "PUBLISH t retry-me");
    CHECK(recv_cmd(b) == "OK");

    auto m1 = recv_cmd_timeout(a, 1000);
    CHECK(m1.has_value());
    uint64_t id = extract_msg_id(*m1);
    CHECK(id > 0);
    CHECK(m1->find(" retry-me") != std::string::npos);

    auto m2 = recv_cmd_timeout(a, 2000);
    CHECK(m2.has_value());
    uint64_t id2 = extract_msg_id(*m2);
    CHECK(id2 == id);
    CHECK(m2->find(" retry-me") != std::string::npos);

    send_cmd(a, "ACK " + std::to_string(id));
    CHECK(recv_cmd(a) == "OK");

    auto m3 = recv_cmd_timeout(a, 500);
    CHECK(!m3.has_value());

    ::close(a);
    ::close(b);
    srv.stop();
}

// Полный request-reply цикл: A подписан на reply-topic, B на req-topic.
// A публикует в req-topic с reply_to=reply-topic correlation_id=42.
// B получает MESSAGE с этими полями, отвечает в reply-topic с тем же corr_id.
// A получает MESSAGE в reply-topic и проверяет corr_id.
void test_request_reply() {
    Config cfg = make_cfg(tmp_db("broker_test_bs_rr.db"));
    BrokerServer srv(cfg);
    srv.start();

    int requester  = tcp_connect(srv.port());  // A
    int responder  = tcp_connect(srv.port());  // B
    CHECK(requester >= 0);
    CHECK(responder >= 0);

    // A подписан на reply-topic (ждёт ответ)
    send_cmd(requester, "SUBSCRIBE reply-topic");
    CHECK(recv_cmd(requester) == "OK");

    // B подписан на req-topic (принимает запросы)
    send_cmd(responder, "SUBSCRIBE req-topic");
    CHECK(recv_cmd(responder) == "OK");

    // A: PUBLISH req-topic ping reply_to=reply-topic correlation_id=corr-42
    send_cmd(requester, "PUBLISH req-topic ping reply_to=reply-topic correlation_id=corr-42");
    CHECK(recv_cmd(requester) == "OK");

    // B получает MESSAGE с полями
    std::string req = recv_cmd(responder);
    CHECK(starts_with(req, "MESSAGE "));
    CHECK(req.find(" req-topic ping") != std::string::npos);
    CHECK(req.find(" reply_to=reply-topic") != std::string::npos);
    CHECK(req.find(" correlation_id=corr-42") != std::string::npos);

    // B: ответить в reply-topic с тем же corr_id
    send_cmd(responder, "PUBLISH reply-topic pong correlation_id=corr-42");
    CHECK(recv_cmd(responder) == "OK");

    // A получает MESSAGE в reply-topic
    std::string resp = recv_cmd(requester);
    CHECK(starts_with(resp, "MESSAGE "));
    CHECK(resp.find(" reply-topic pong") != std::string::npos);
    CHECK(resp.find(" correlation_id=corr-42") != std::string::npos);

    ::close(requester);
    ::close(responder);
    srv.stop();
}
