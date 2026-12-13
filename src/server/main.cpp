#include "core/broker/BrokerServer.h"
#include "core/util/Config.h"
#include "core/util/Logger.h"

#include <chrono>
#include <csignal>
#include <exception>
#include <iostream>
#include <string>
#include <thread>

namespace {
volatile std::sig_atomic_t g_stop = 0;
void on_signal(int) { g_stop = 1; }
}  // namespace

int main(int argc, char** argv) {
    try {
        std::string cfg_path = "config/broker.conf";
        for (int i = 1; i < argc; ++i) {
            std::string a = argv[i];
            if (a == "--config") {
                if (i + 1 < argc) { cfg_path = argv[i + 1]; break; }
            } else if (a.rfind("--config=", 0) == 0) {
                cfg_path = a.substr(9);
                break;
            }
        }

        Config cfg = Config::from_file(cfg_path);
        cfg.apply_cli(argc, argv);
        cfg.validate();

        Logger::instance().init(parse_level(cfg.log_level), cfg.log_file);
        LOG_INFO("main", "starting broker: " << cfg.to_string());

        BrokerServer server(cfg);
        server.start();

        std::signal(SIGINT,  on_signal);
        std::signal(SIGTERM, on_signal);

        LOG_INFO("main", "broker listening on port " << server.port()
                          << ", press Ctrl+C to stop");
        while (!g_stop) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }

        LOG_INFO("main", "shutdown signal received");
        server.stop();
        LOG_INFO("main", "broker stopped cleanly");
    } catch (const std::exception& e) {
        std::cerr << "fatal: " << e.what() << "\n";
        return 1;
    }
    return 0;
}
