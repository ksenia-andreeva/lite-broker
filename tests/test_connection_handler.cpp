#include "core/broker/BrokerServer.h"
#include "core/broker/ConnectionHandler.h"
#include "core/broker/TopicRegistry.h"
#include "core/net/Framing.h"
#include "core/net/Socket.h"
#include "core/net/TcpServer.h"

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

extern int g_checks;
extern int g_failures;
#define CHECK(cond) do { \
    ++g_checks; \
    if (!(cond)) { ++g_failures; \
        std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); } \
} while (0)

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

void send_cmd(int fd, std::string_view cmd) {
    write_frame(fd, cmd);
}

std::string recv_cmd(int fd) {
    auto f = read_frame(fd);
    if (!f.has_value()) return {};
    return std::string(f->begin(), f->end());
}

bool wait_until(const std::function<bool()>& pred, int max_ms = 2000) {
    for (int e = 0; e < max_ms; e += 5) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return pred();
}

bool starts_with(const std::string& s, const std::string& p) {
    return s.size() >= p.size() && s.compare(0, p.size(), p) == 0;
}

}  // namespace

void test_connection_handler() {
    // --- pub/sub end-to-end ---------------------------------------------------
    {
        TopicRegistry registry;
        std::atomic<uint64_t> next_id{1};
        TcpServer server("127.0.0.1", 0, 4, [&](Socket client) {
            ConnectionHandler h(std::move(client), registry, BrokerContext{},
                                next_id.fetch_add(1));
            h.run();
        });
        server.start();
        uint16_t port = server.port();

        int a = tcp_connect(port);
        int b = tcp_connect(port);
        CHECK(a >= 0);
        CHECK(b >= 0);

        send_cmd(a, "SUBSCRIBE news");
        CHECK(recv_cmd(a) == "OK");
        CHECK(registry.subscriber_count("news") == 1);

        send_cmd(b, "PUBLISH news hello-world");
        CHECK(recv_cmd(b) == "OK");

        std::string msg = recv_cmd(a);
        CHECK(starts_with(msg, "MESSAGE "));
        CHECK(msg.find(" news hello-world") != std::string::npos);

        send_cmd(b, "DISCONNECT");
        ::close(b);
        ::close(a);
        server.stop();
    }

    // --- SUBSCRIBE дважды → второй ERROR -------------------------------------
    {
        TopicRegistry registry;
        std::atomic<uint64_t> next_id{1};
        TcpServer server("127.0.0.1", 0, 2, [&](Socket client) {
            ConnectionHandler h(std::move(client), registry, BrokerContext{},
                                next_id.fetch_add(1));
            h.run();
        });
        server.start();

        int a = tcp_connect(server.port());
        send_cmd(a, "SUBSCRIBE news");
        CHECK(recv_cmd(a) == "OK");
        send_cmd(a, "SUBSCRIBE news");
        std::string resp = recv_cmd(a);
        CHECK(starts_with(resp, "ERROR ALREADY_SUBSCRIBED"));

        ::close(a);
        server.stop();
    }

    // --- PUBLISH в пустой топик: OK, ноль подписчиков ------------------------
    {
        TopicRegistry registry;
        std::atomic<uint64_t> next_id{1};
        TcpServer server("127.0.0.1", 0, 2, [&](Socket client) {
            ConnectionHandler h(std::move(client), registry, BrokerContext{},
                                next_id.fetch_add(1));
            h.run();
        });
        server.start();

        int b = tcp_connect(server.port());
        send_cmd(b, "PUBLISH nobody-here hello");
        CHECK(recv_cmd(b) == "OK");
        CHECK(registry.subscriber_count("nobody-here") == 0);

        ::close(b);
        server.stop();
    }

    // --- неизвестная команда → ERROR BAD_COMMAND -----------------------------
    {
        TopicRegistry registry;
        std::atomic<uint64_t> next_id{1};
        TcpServer server("127.0.0.1", 0, 2, [&](Socket client) {
            ConnectionHandler h(std::move(client), registry, BrokerContext{},
                                next_id.fetch_add(1));
            h.run();
        });
        server.start();

        int c = tcp_connect(server.port());
        send_cmd(c, "FOOBAR");
        std::string resp = recv_cmd(c);
        CHECK(starts_with(resp, "ERROR BAD_COMMAND"));

        ::close(c);
        server.stop();
    }

    // --- ACK → OK (пока) ------------------------------------------------------
    {
        TopicRegistry registry;
        std::atomic<uint64_t> next_id{1};
        TcpServer server("127.0.0.1", 0, 2, [&](Socket client) {
            ConnectionHandler h(std::move(client), registry, BrokerContext{},
                                next_id.fetch_add(1));
            h.run();
        });
        server.start();

        int c = tcp_connect(server.port());
        send_cmd(c, "ACK 42");
        CHECK(recv_cmd(c) == "OK");

        ::close(c);
        server.stop();
    }

    // --- STATS ----------------------------------------------------------------
    {
        TopicRegistry registry;
        std::atomic<uint64_t> next_id{1};
        TcpServer server("127.0.0.1", 0, 2, [&](Socket client) {
            ConnectionHandler h(std::move(client), registry, BrokerContext{},
                                next_id.fetch_add(1));
            h.run();
        });
        server.start();

        int a = tcp_connect(server.port());
        int b = tcp_connect(server.port());
        send_cmd(a, "SUBSCRIBE x");
        CHECK(recv_cmd(a) == "OK");
        send_cmd(b, "SUBSCRIBE x");
        CHECK(recv_cmd(b) == "OK");
        send_cmd(a, "STATS");
        std::string s = recv_cmd(a);
        CHECK(starts_with(s, "STATS topics=1 subs=2"));

        ::close(a);
        ::close(b);
        server.stop();
    }

    // --- обрыв соединения снимает подписки ------------------------------------
    {
        TopicRegistry registry;
        std::atomic<uint64_t> next_id{1};
        TcpServer server("127.0.0.1", 0, 2, [&](Socket client) {
            ConnectionHandler h(std::move(client), registry, BrokerContext{},
                                next_id.fetch_add(1));
            h.run();
        });
        server.start();

        int a = tcp_connect(server.port());
        send_cmd(a, "SUBSCRIBE news");
        CHECK(recv_cmd(a) == "OK");
        CHECK(registry.subscriber_count("news") == 1);

        ::close(a);

        CHECK(wait_until([&] { return registry.subscriber_count("news") == 0; }));
        server.stop();
    }

    // --- DISCONNECT закрывает соединение -------------------------------------
    {
        TopicRegistry registry;
        std::atomic<uint64_t> next_id{1};
        TcpServer server("127.0.0.1", 0, 2, [&](Socket client) {
            ConnectionHandler h(std::move(client), registry, BrokerContext{},
                                next_id.fetch_add(1));
            h.run();
        });
        server.start();

        int a = tcp_connect(server.port());
        send_cmd(a, "DISCONNECT");
        auto resp = read_frame(a);
        CHECK(!resp.has_value());

        ::close(a);
        server.stop();
    }

    // --- BrokerServer: сборка в сборе ----------------------------------------
    // ВАЖНО: НЕ вызываем cfg.validate() — validate() требует port != 0,
    // а тест специально ставит port=0 для эфемерного порта.
    // TcpServer сам умеет bind(0) → ядро выделит свободный порт.
    {
        Config cfg;
        cfg.port      = 0;      // эфемерный
        cfg.pool_size = 2;
        cfg.log_level = "INFO";
        cfg.log_file  = "/tmp/broker_test_bs.log";
        // validate() НЕ вызываем — port=0 легален для bind(), но не для
        // реального брокера (там это почти наверняка ошибка пользователя).

        BrokerServer srv(cfg);
        srv.start();
        CHECK(srv.port() > 0);
        int fd = tcp_connect(srv.port());
        CHECK(fd >= 0);
        ::close(fd);
        srv.stop();
        srv.stop();
        ++g_checks;
    }
}
