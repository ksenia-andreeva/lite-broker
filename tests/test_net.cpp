#include "core/net/Framing.h"
#include "core/net/Socket.h"

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <fcntl.h>
#include <netinet/in.h>
#include <stdexcept>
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
#define CHECK_THROWS(expr) do { \
    ++g_checks; bool _threw = false; \
    try { (void)(expr); } catch (...) { _threw = true; } \
    if (!_threw) { ++g_failures; \
        std::fprintf(stderr, "FAIL %s:%d: expected throw: %s\n", \
                     __FILE__, __LINE__, #expr); } \
} while (0)

namespace {

// Двухсторонний socketpair: возвращает пару fd. Тест закрывает их сам.
struct FdPair {
    int a = -1;
    int b = -1;
    FdPair() {
        int fds[2];
        if (::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) != 0) {
            throw std::runtime_error("socketpair() failed");
        }
        a = fds[0];
        b = fds[1];
    }
    ~FdPair() {
        if (a >= 0) ::close(a);
        if (b >= 0) ::close(b);
    }
    FdPair(const FdPair&) = delete;
    FdPair& operator=(const FdPair&) = delete;
};

// Проверить, что fd закрыт (fcntl F_GETFD даёт EBADF).
bool fd_is_closed(int fd) {
    return ::fcntl(fd, F_GETFD) == -1 && errno == EBADF;
}

}  // namespace

void test_socket() {
    // --- Базовое создание -----------------------------------------------------
    // Ловит: socket() не создаёт fd (например, забыт AF_INET).
    {
        Socket s;
        CHECK(s.valid());
        CHECK(s.fd() >= 0);
    }

    // --- RAII: close() освобождает fd ----------------------------------------
    // Ловит: утечку fd — самое частое последствие забытого close().
    // Брокер с утечкой fd за час работы упрётся в лимит 1024.
    {
        int fd_copy;
        {
            Socket s;
            fd_copy = s.fd();
            CHECK(!fd_is_closed(fd_copy));
            s.close();
            CHECK(!s.valid());
            CHECK(fd_is_closed(fd_copy));
        }
    }

    // --- Move-конструктор ----------------------------------------------------
    // Ловит: два объекта владеют одним fd → double close при выходе.
    {
        Socket a;
        int fd_a = a.fd();
        Socket b(std::move(a));
        CHECK(!a.valid());       // исходный обнулён
        CHECK(b.valid());
        CHECK(b.fd() == fd_a);   // тот же fd перешёл к b
    }

    // --- Move-присваивание ---------------------------------------------------
    // Ловит: утечку fd у приёмника (b) при присваивании.
    {
        Socket a;
        Socket b;
        int fd_a = a.fd();
        int fd_b = b.fd();
        b = std::move(a);
        CHECK(!a.valid());
        CHECK(b.fd() == fd_a);
        CHECK(fd_is_closed(fd_b));  // старый fd b закрыт
    }

    // --- set_reuse_addr не бросает на валидном fd ---------------------------
    // Ловит: неправильный SOL_SOCKET/SO_REUSEADDR — тогда перезапуск
    // брокера на том же порту будет падать с EADDRINUSE.
    {
        Socket s;
        s.set_reuse_addr();  // не бросает
        ++g_checks;
    }

    // --- bind с невалидным host ----------------------------------------------
    // Ловит: молчаливый bind в INADDR_ANY при опечатке в IP.
    {
        Socket s;
        CHECK_THROWS(s.bind("not-an-ip", 0));
    }

    // --- local_port после bind(port=0) ---------------------------------------
    // Ловит: getsockname не работает — тогда тесты не узнают реальный порт.
    {
        Socket s;
        s.bind("127.0.0.1", 0);
        uint16_t port = s.local_port();
        CHECK(port > 0);
    }

    // --- bind + listen + accept с реальным клиентом --------------------------
    // Ловит: невозможность принять TCP-соединение. Это самый важный тест:
    // без него не будет работать TcpServer в фазе 2.2.
    {
        Socket server;
        server.set_reuse_addr();
        server.bind("127.0.0.1", 0);
        server.listen();
        uint16_t port = server.local_port();

        std::atomic<bool> connected{false};
        std::thread client([port, &connected] {
            int fd = ::socket(AF_INET, SOCK_STREAM, 0);
            if (fd < 0) return;
            sockaddr_in addr{};
            addr.sin_family = AF_INET;
            addr.sin_port   = htons(port);
            ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
            if (::connect(fd, reinterpret_cast<sockaddr*>(&addr),
                          sizeof(addr)) == 0) {
                connected.store(true);
                // Держим соединение открытым, пока сервер не примет
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
            ::close(fd);
        });

        Socket conn = server.accept();
        client.join();
        CHECK(connected.load());
        CHECK(conn.valid());
    }
}

void test_framing() {
    // --- Базовый round-trip ---------------------------------------------------
    // Ловит: несовпадение кодировки длины (htonl/ntohl), потерю байт.
    {
        FdPair p;
        std::string msg = "hello, world";
        write_frame(p.a, msg);
        auto got = read_frame(p.b);
        CHECK(got.has_value());
        CHECK(got->size() == msg.size());
        CHECK(std::string(got->begin(), got->end()) == msg);
    }

    // --- Пустой кадр ----------------------------------------------------------
    // Ловит: length=0 трактуется как EOF. Пустой кадр — валидный кадр.
    {
        FdPair p;
        write_frame(p.a, "", 0);
        auto got = read_frame(p.b);
        CHECK(got.has_value());
        CHECK(got->empty());
    }

    // --- Большой кадр (100 KB) ------------------------------------------------
    // Ловит: ошибку в цикле write_all/read_all при больших данных
    // (send/recv возвращают не всё сразу).
    {
        FdPair p;
        std::vector<uint8_t> big(100'000);
        for (size_t i = 0; i < big.size(); ++i) {
            big[i] = static_cast<uint8_t>(i & 0xFF);
        }
        write_frame(p.a, big);
        auto got = read_frame(p.b);
        CHECK(got.has_value());
        CHECK(got->size() == big.size());
        CHECK(*got == big);
    }

    // --- EOF в начале кадра → nullopt ----------------------------------------
    // Ловит: чистый EOF трактуется как ошибка. Контракт read_frame:
    // клиент ушёл на границе кадра — это nullopt, не исключение.
    {
        FdPair p;
        ::close(p.a);  // клиент закрыл соединение
        p.a = -1;
        auto got = read_frame(p.b);
        CHECK(!got.has_value());
    }

    // --- EOF посреди кадра → исключение --------------------------------------
    // Ловит: битый протокол (заголовок обещал 100, пришло 10, клиент ушёл)
    // трактуется как nullopt — тогда ConnectionHandler потеряет сообщение
    // без диагностики.
    {
        FdPair p;
        uint32_t len = htonl(100);
        ::send(p.a, &len, 4, 0);
        ::send(p.a, "0123456789", 10, 0);
        ::close(p.a);
        p.a = -1;
        CHECK_THROWS(read_frame(p.b));
    }

    // --- Слишком большой кадр → исключение -----------------------------------
    // Ловит: клиент присылает length=20MB, брокер пытается выделить 20MB
    // под пустое сообщение (DoS). kMaxFrameSize = 16MB должен отсечь.
    {
        FdPair p;
        uint32_t len = htonl(20u * 1024u * 1024u);
        ::send(p.a, &len, 4, 0);
        CHECK_THROWS(read_frame(p.b));
    }

    // --- Частичное чтение: заголовок приходит по байту ------------------------
    // Ловит: read_frame использует один recv и не дочитывает до конца.
    // Это КЛАССИЧЕСКАЯ ошибка новичков: recv возвращает «сколько пришло»,
    // а не «сколько просили». Писатель шлёт по байту с задержкой 5 мс.
    {
        FdPair p;
        std::string msg = "partial-test";
        std::thread writer([&p, msg] {
            uint32_t len = htonl(static_cast<uint32_t>(msg.size()));
            const char* lp = reinterpret_cast<const char*>(&len);
            for (int i = 0; i < 4; ++i) {
                ::send(p.a, lp + i, 1, 0);
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            ::send(p.a, msg.data(), msg.size() / 2, 0);
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            ::send(p.a, msg.data() + msg.size() / 2,
                   msg.size() - msg.size() / 2, 0);
        });
        auto got = read_frame(p.b);
        writer.join();
        CHECK(got.has_value());
        CHECK(std::string(got->begin(), got->end()) == "partial-test");
    }

    // --- Частичная отправка: большой кадр + маленький SO_SNDBUF --------------
    // Ловит: write_frame делает один send и не доотправляет остаток.
    // Маленький SO_SNDBUF (1KB) + кадр 100KB → send гарантированно вернёт
    // меньше, чем просили, и write_all должен это обработать.
    {
        FdPair p;
        int sndbuf = 1024;
        ::setsockopt(p.a, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf));

        std::optional<std::vector<uint8_t>> reader_result;
        std::thread reader([&p, &reader_result] {
            reader_result = read_frame(p.b);
        });

        std::vector<uint8_t> big(100'000, 0xAB);
        write_frame(p.a, big);   // заблокируется, пока reader не прочитает
        reader.join();

        CHECK(reader_result.has_value());
        CHECK(reader_result->size() == big.size());
        CHECK((*reader_result)[0] == 0xAB);
        CHECK((*reader_result)[big.size() - 1] == 0xAB);
    }
}

// ---- test_tcp_server --------------------------------------------------------
// Проверяет acceptor+pool в сборе. Использует реальный TCP через 127.0.0.1.

#include "core/net/TcpServer.h"

#include <atomic>
#include <chrono>
#include <thread>

namespace {

// Подключиться к 127.0.0.1:port. Возвращает fd или -1. Тест закрывает сам.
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

// Ждать, пока atomic<int> достигнет target (до max_ms). Возвращает true,
// если достиг. Нужно для детерминизма: без ожидания тест может
// прочитать счётчик до того, как handler выполнится.
bool wait_until(std::atomic<int>& v, int target, int max_ms = 2000) {
    for (int elapsed = 0; elapsed < max_ms; elapsed += 5) {
        if (v.load() >= target) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return v.load() >= target;
}

}  // namespace

void test_tcp_server() {
    // --- Конструктор: пустой handler / 0 workers — ошибка ---------------------
    {
        CHECK_THROWS(TcpServer("127.0.0.1", 0, 1, TcpServer::ClientHandler{}));
    }
    {
        CHECK_THROWS(TcpServer("127.0.0.1", 0, 0, [](Socket){}));
    }

    // --- Конструктор: bind на занятый порт — ошибка --------------------------
    // Ловит: SO_REUSEADDR позволяет bind поверх активного listen
    // (на Linux — нет, но проверить стоит).
    {
        TcpServer s1("127.0.0.1", 0, 1, [](Socket){});
        uint16_t port = s1.port();
        CHECK_THROWS(TcpServer("127.0.0.1", port, 1, [](Socket){}));
    }

    // --- port() возвращает реальный эфемерный порт ---------------------------
    // Ловит: bind(0) не разрешается в конкретный номер — тогда тесты
    // не смогут подключиться.
    {
        TcpServer s("127.0.0.1", 0, 1, [](Socket){});
        CHECK(s.port() > 0);
    }

    // --- Базовый echo --------------------------------------------------------
    // Ловит: базовую неработоспособность — acceptor не принимает,
    // handler не вызывается, pool не выполняет задачи.
    {
        std::atomic<int> handled{0};
        TcpServer server("127.0.0.1", 0, 2, [&](Socket client) {
            handled.fetch_add(1);
            auto frame = read_frame(client.fd());
            if (frame.has_value()) {
                write_frame(client.fd(), *frame);
            }
        });
        server.start();

        int fd = tcp_connect(server.port());
        CHECK(fd >= 0);

        write_frame(fd, "hello");
        auto resp = read_frame(fd);
        CHECK(resp.has_value());
        CHECK(std::string(resp->begin(), resp->end()) == "hello");

        ::close(fd);
        server.stop();
        CHECK(handled.load() == 1);
    }

    // --- Несколько клиентов параллельно --------------------------------------
    // Ловит: сериализацию в acceptor (handler'ы должны идти параллельно),
    // потерю клиентов, перепутанные ответы.
    {
        std::atomic<int> handled{0};
        TcpServer server("127.0.0.1", 0, 4, [&](Socket client) {
            handled.fetch_add(1);
            auto frame = read_frame(client.fd());
            if (frame.has_value()) {
                write_frame(client.fd(), *frame);
            }
        });
        server.start();

        constexpr int N = 5;
        std::atomic<int> echoed{0};
        std::vector<std::thread> clients;
        for (int i = 0; i < N; ++i) {
            clients.emplace_back([&, i] {
                int fd = tcp_connect(server.port());
                if (fd < 0) return;
                std::string msg = "client-" + std::to_string(i);
                write_frame(fd, msg);
                auto resp = read_frame(fd);
                if (resp.has_value() &&
                    std::string(resp->begin(), resp->end()) == msg) {
                    echoed.fetch_add(1);
                }
                ::close(fd);
            });
        }
        for (auto& c : clients) c.join();

        server.stop();
        CHECK(handled.load() == N);
        CHECK(echoed.load() == N);
    }

    // --- stop() дожидается in-flight handler'ов ------------------------------
    // Ловит: stop() не ждёт handler — при SIGTERM клиент получит обрыв,
    // а не OK. Для graceful shutdown в фазе 5 это критично.
    {
        std::atomic<bool> handler_started{false};
        std::atomic<bool> handler_done{false};
        TcpServer server("127.0.0.1", 0, 1, [&](Socket) {
            handler_started.store(true);
            std::this_thread::sleep_for(std::chrono::milliseconds(150));
            handler_done.store(true);
        });
        server.start();

        int fd = tcp_connect(server.port());
        CHECK(fd >= 0);
        // Ждём, пока handler начнётся, и убеждаемся, что ещё не закончился.
        for (int i = 0; i < 100 && !handler_started.load(); ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        CHECK(handler_started.load());
        CHECK(!handler_done.load());

        server.stop();  // должен подождать handler
        CHECK(handler_done.load());
        ::close(fd);
    }

    // --- исключение в handler'е не роняет сервер -----------------------------
    // Ловит: первый throw в handler'е убивает worker и/или весь сервер.
    // Пул должен поймать, залогировать, продолжить принимать.
    {
        std::atomic<int> calls{0};
        std::atomic<bool> first_done{false};
        TcpServer server("127.0.0.1", 0, 1, [&](Socket) {
            int n = calls.fetch_add(1) + 1;
            if (n == 1) {
                first_done.store(true);
                throw std::runtime_error("test-boom");
            }
        });
        server.start();

        int fd1 = tcp_connect(server.port());
        CHECK(fd1 >= 0);
        ::close(fd1);
        // Ждём, пока первый handler вызовется и бросит.
        for (int i = 0; i < 100 && !first_done.load(); ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        CHECK(first_done.load());

        // Второй клиент должен приняться и обработаться.
        int fd2 = tcp_connect(server.port());
        CHECK(fd2 >= 0);
        ::close(fd2);
        CHECK(wait_until(calls, 2));

        server.stop();
        CHECK(calls.load() == 2);
    }

    // --- stop() без start() не виснет ----------------------------------------
    {
        TcpServer server("127.0.0.1", 0, 1, [](Socket){});
        server.stop();   // acceptor не запускался — joinable() == false
        ++g_checks;      // дошли
    }

    // --- stop() идемпотентен -------------------------------------------------
    {
        TcpServer server("127.0.0.1", 0, 1, [](Socket){});
        server.start();
        server.stop();
        server.stop();   // не должно ни бросать, ни висеть
        ++g_checks;
    }

    // --- start() дважды — no-op ----------------------------------------------
    {
        TcpServer server("127.0.0.1", 0, 1, [](Socket){});
        server.start();
        server.start();  // не должно ни бросать, ни создавать второй thread
        ++g_checks;
        server.stop();
    }
}
