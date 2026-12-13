// broker_load_client — тестовые «модельки» клиентов для проверки брокера.
//
// Четыре режима:
//   sensor       — producer: шлёт N сообщений в топик с заданным интервалом
//   logger       — consumer: подписан на топик, читает и ACK'ает всё за duration сек
//   rpc-service  — responder: принимает запросы, отвечает в reply_topic
//   rpc-client   — requester: шлёт N запросов, ждёт N ответов по correlation_id
//
// Использование:
//   broker_load_client sensor      <port> <topic> <count> <interval_ms> <payload>
//   broker_load_client logger      <port> <topic> <duration_sec>
//   broker_load_client rpc-service <port> <req_topic> <reply_topic>
//   broker_load_client rpc-client  <port> <req_topic> <reply_topic> <count>

#include "core/net/Socket.h"
#include "core/net/Framing.h"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <poll.h>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

namespace {

std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop = true; }

Socket tcp_connect(const std::string& host, uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) throw std::runtime_error("socket()");
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
        ::close(fd); throw std::runtime_error("inet_pton");
    }
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(fd); throw std::runtime_error("connect()");
    }
    return Socket(fd);
}

std::string recv_str(int fd) {
    auto f = read_frame(fd);
    if (!f.has_value()) throw std::runtime_error("connection closed");
    return std::string(f->begin(), f->end());
}

void send_str(int fd, const std::string& s) { write_frame(fd, s); }

bool recv_str_timeout(int fd, int timeout_ms, std::string& out) {
    struct pollfd p{fd, POLLIN, 0};
    if (::poll(&p, 1, timeout_ms) <= 0) return false;
    try { out = recv_str(fd); } catch (...) { return false; }
    return true;
}

std::string extract_field(const std::string& msg, const std::string& key) {
    std::string needle = " " + key + "=";
    size_t pos = msg.find(needle);
    if (pos == std::string::npos) return "";
    pos += needle.size();
    size_t end = msg.find(' ', pos);
    if (end == std::string::npos) end = msg.size();
    return msg.substr(pos, end - pos);
}

std::string ack_for_message(const std::string& msg) {
    std::istringstream is(msg);
    std::string tag, id_s; is >> tag >> id_s;
    return "ACK " + id_s;
}

// ---- sensor (producer) ----
int run_sensor(int argc, char** argv) {
    if (argc < 7) { std::cerr << "usage: sensor <port> <topic> <count> <interval_ms> <payload>\n"; return 1; }
    auto port = static_cast<uint16_t>(std::stoi(argv[2]));
    std::string topic = argv[3];
    int count = std::stoi(argv[4]);
    int interval_ms = std::stoi(argv[5]);
    std::string payload = argv[6];

    Socket sock = tcp_connect("127.0.0.1", port);
    auto t0 = std::chrono::steady_clock::now();
    int sent = 0;
    for (int i = 0; i < count && !g_stop.load(); ++i) {
        std::string body = "PUBLISH " + topic + " " + payload + ":" + std::to_string(i);
        send_str(sock.fd(), body);
        if (recv_str(sock.fd()) != "OK") { std::cerr << "unexpected reply\n"; return 2; }
        ++sent;
        if (interval_ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(interval_ms));
    }
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0).count();
    std::cout << "[sensor] sent=" << sent << " topic=" << topic << " elapsed=" << ms << "ms";
    if (ms > 0) std::cout << " rate=" << (sent * 1000.0 / ms) << " msg/s";
    std::cout << "\n";
    return 0;
}

// ---- logger (consumer) ----
int run_logger(int argc, char** argv) {
    if (argc < 5) { std::cerr << "usage: logger <port> <topic> <duration_sec>\n"; return 1; }
    auto port = static_cast<uint16_t>(std::stoi(argv[2]));
    std::string topic = argv[3];
    int duration_s = std::stoi(argv[4]);

    Socket sock = tcp_connect("127.0.0.1", port);
    send_str(sock.fd(), "SUBSCRIBE " + topic);
    if (recv_str(sock.fd()) != "OK") { std::cerr << "SUBSCRIBE failed\n"; return 2; }

    auto t_end = std::chrono::steady_clock::now() + std::chrono::seconds(duration_s);
    auto t0 = std::chrono::steady_clock::now();
    int received = 0;
    while (!g_stop.load() && std::chrono::steady_clock::now() < t_end) {
        std::string msg;
        if (!recv_str_timeout(sock.fd(), 200, msg)) continue;
        if (msg.rfind("MESSAGE ", 0) != 0) continue;
        ++received;
        try { send_str(sock.fd(), ack_for_message(msg)); (void)recv_str(sock.fd()); }
        catch (...) {}
    }
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0).count();
    std::cout << "[logger] topic=" << topic << " received=" << received << " in " << ms << "ms";
    if (ms > 0) std::cout << " rate=" << (received * 1000.0 / ms) << " msg/s";
    std::cout << "\n";
    return 0;
}

// ---- rpc-service (responder) ----
int run_rpc_service(int argc, char** argv) {
    if (argc < 5) { std::cerr << "usage: rpc-service <port> <req_topic> <reply_topic>\n"; return 1; }
    auto port = static_cast<uint16_t>(std::stoi(argv[2]));
    std::string req_topic = argv[3], reply_topic = argv[4];

    Socket sock = tcp_connect("127.0.0.1", port);
    send_str(sock.fd(), "SUBSCRIBE " + req_topic);
    if (recv_str(sock.fd()) != "OK") { std::cerr << "SUBSCRIBE failed\n"; return 2; }

    int handled = 0;
    while (!g_stop.load()) {
        std::string msg;
        if (!recv_str_timeout(sock.fd(), 200, msg)) continue;
        if (msg.rfind("MESSAGE ", 0) != 0) continue;
        std::string corr      = extract_field(msg, "correlation_id");
        std::string reply_to  = extract_field(msg, "reply_to");
        try { send_str(sock.fd(), ack_for_message(msg)); (void)recv_str(sock.fd()); }
        catch (...) {}
        if (corr.empty() || reply_to.empty()) continue;
        try {
            send_str(sock.fd(), "PUBLISH " + reply_to + " pong correlation_id=" + corr);
            (void)recv_str(sock.fd());
            ++handled;
        } catch (...) {}
    }
    std::cout << "[rpc-service] handled=" << handled << "\n";
    return 0;
}

// ---- rpc-client (requester) ----
int run_rpc_client(int argc, char** argv) {
    if (argc < 6) { std::cerr << "usage: rpc-client <port> <req_topic> <reply_topic> <count>\n"; return 1; }
    auto port = static_cast<uint16_t>(std::stoi(argv[2]));
    std::string req_topic = argv[3], reply_topic = argv[4];
    int count = std::stoi(argv[5]);

    Socket sock = tcp_connect("127.0.0.1", port);
    send_str(sock.fd(), "SUBSCRIBE " + reply_topic);
    if (recv_str(sock.fd()) != "OK") { std::cerr << "SUBSCRIBE failed\n"; return 2; }

    auto t0 = std::chrono::steady_clock::now();
    int matched = 0;
    for (int i = 0; i < count && !g_stop.load(); ++i) {
        std::string corr = "corr-" + std::to_string(i);
        try {
            send_str(sock.fd(),
                     "PUBLISH " + req_topic + " ping reply_to=" + reply_topic +
                     " correlation_id=" + corr);
            (void)recv_str(sock.fd());  // OK на PUBLISH
        } catch (...) { break; }

        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
        bool got = false;
        while (!g_stop.load() && std::chrono::steady_clock::now() < deadline) {
            std::string msg;
            if (!recv_str_timeout(sock.fd(), 200, msg)) continue;
            if (msg.rfind("MESSAGE ", 0) != 0) continue;
            try { send_str(sock.fd(), ack_for_message(msg)); (void)recv_str(sock.fd()); }
            catch (...) {}
            if (extract_field(msg, "correlation_id") == corr) { got = true; break; }
        }
        if (got) ++matched;
        else     std::cerr << "[rpc-client] timeout corr=" << corr << "\n";
    }
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0).count();
    std::cout << "[rpc-client] matched=" << matched << "/" << count << " elapsed=" << ms << "ms\n";
    return matched == count ? 0 : 4;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 3) {
        std::cerr << "usage: broker_load_client <mode> <port> [args]\n"
                     "  modes: sensor | logger | rpc-service | rpc-client\n";
        return 1;
    }
    std::signal(SIGINT,  on_signal);
    std::signal(SIGTERM, on_signal);
    std::string mode = argv[1];
    try {
        if (mode == "sensor")      return run_sensor(argc, argv);
        if (mode == "logger")      return run_logger(argc, argv);
        if (mode == "rpc-service") return run_rpc_service(argc, argv);
        if (mode == "rpc-client")  return run_rpc_client(argc, argv);
        std::cerr << "unknown mode: " << mode << "\n";
        return 1;
    } catch (const std::exception& e) {
        std::cerr << "fatal: " << e.what() << "\n";
        return 1;
    }
}