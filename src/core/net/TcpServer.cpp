#include "core/net/TcpServer.h"
#include "core/util/Logger.h"

#include <memory>          // shared_ptr
#include <stdexcept>
#include <sys/socket.h>    // shutdown

TcpServer::TcpServer(const std::string& host, uint16_t port,
                     std::size_t n_workers, ClientHandler handler)
    : host_(host)
    , port_(port)
    , n_workers_(n_workers)
    , handler_(std::move(handler))
    , pool_(n_workers) {
    if (!handler_) {
        throw std::invalid_argument("TcpServer: empty handler");
    }

    listener_.set_reuse_addr();
    listener_.bind(host_, port_);
    listener_.listen();

    port_ = listener_.local_port();
    LOG_INFO("net", "TcpServer constructed: " << host_ << ":" << port_
                     << " workers=" << n_workers_);
}

TcpServer::~TcpServer() {
    stop();
}

void TcpServer::start() {
    if (acceptor_thread_.joinable()) {
        return;
    }
    acceptor_thread_ = std::thread([this] { acceptor_loop(); });
    LOG_INFO("net", "TcpServer started");
}

void TcpServer::stop() {
    bool expected = false;
    if (!stop_.compare_exchange_strong(expected, true)) {
        return;
    }

    if (listener_.valid()) {
        ::shutdown(listener_.fd(), SHUT_RDWR);
    }

    if (acceptor_thread_.joinable()) {
        acceptor_thread_.join();
    }

    pool_.shutdown();
    LOG_INFO("net", "TcpServer stopped");
}

void TcpServer::acceptor_loop() {
    while (!stop_.load(std::memory_order_relaxed)) {
        Socket client;
        try {
            client = listener_.accept();
        } catch (const std::exception& e) {
            if (stop_.load(std::memory_order_relaxed)) {
                break;
            }
            LOG_WARN("net", "accept failed: " << e.what());
            continue;
        }

        // std::function требует copy-constructible callable. Лямбда с захватом
        // Socket по move — не copy-constructible, потому что Socket move-only.
        // Оборачиваем в shared_ptr<Socket>: лямбда копирует shared_ptr
        // (счётчик ссылок), а внутри перемещает *shared_ptr в handler_.
        auto client_sp = std::make_shared<Socket>(std::move(client));

        try {
            pool_.submit([this, client_sp]() {
                try {
                    handler_(std::move(*client_sp));
                } catch (const std::exception& e) {
                    LOG_ERROR("net", "handler threw: " << e.what());
                    throw;
                }
            });
        } catch (const std::exception& e) {
            if (stop_.load(std::memory_order_relaxed)) {
                break;
            }
            LOG_WARN("net", "submit failed: " << e.what());
        }
    }
    LOG_DEBUG("net", "acceptor loop exited");
}
