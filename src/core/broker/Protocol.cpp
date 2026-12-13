#include "core/broker/Protocol.h"

#include <cctype>
#include <vector>

namespace {

std::vector<std::string_view> split_tokens(std::string_view s) {
    std::vector<std::string_view> tokens;
    size_t i = 0;
    while (i < s.size()) {
        while (i < s.size() && std::isspace(static_cast<unsigned char>(s[i]))) ++i;
        if (i >= s.size()) break;
        size_t j = i;
        while (j < s.size() && !std::isspace(static_cast<unsigned char>(s[j]))) ++j;
        tokens.push_back(s.substr(i, j - i));
        i = j;
    }
    return tokens;
}

bool starts_with(std::string_view s, std::string_view prefix) {
    return s.size() >= prefix.size() && s.compare(0, prefix.size(), prefix) == 0;
}

uint64_t parse_uint64(std::string_view s, const std::string& field) {
    if (s.empty()) throw ProtocolError("BAD_ID", field + ": empty");
    if (s[0] == '-' || s[0] == '+')
        throw ProtocolError("BAD_ID", field + ": sign not allowed");
    try {
        size_t pos = 0;
        unsigned long long v = std::stoull(std::string(s), &pos);
        if (pos != s.size())
            throw ProtocolError("BAD_ID", field + ": trailing chars: '" + std::string(s) + "'");
        return static_cast<uint64_t>(v);
    } catch (const ProtocolError&) {
        throw;
    } catch (const std::exception&) {
        throw ProtocolError("BAD_ID", field + ": not a number: '" + std::string(s) + "'");
    }
}

}  // namespace

Command parse_command(std::string_view line) {
    auto tokens = split_tokens(line);
    if (tokens.empty()) throw ProtocolError("BAD_COMMAND", "empty command");

    const std::string verb(tokens[0]);
    Command cmd{};

    if (verb == "SUBSCRIBE") {
        if (tokens.size() != 2) throw ProtocolError("BAD_ARGS", "SUBSCRIBE: expected 1 argument");
        if (tokens[1].empty()) throw ProtocolError("BAD_TOPIC", "empty topic");
        cmd.type  = CommandType::Subscribe;
        cmd.topic = std::string(tokens[1]);
    } else if (verb == "PUBLISH") {
        if (tokens.size() < 3) throw ProtocolError("BAD_ARGS", "PUBLISH: expected <topic> <payload>");
        cmd.type  = CommandType::Publish;
        cmd.topic = std::string(tokens[1]);
        if (cmd.topic.empty()) throw ProtocolError("BAD_TOPIC", "empty topic");

        size_t keyword_start = tokens.size();
        for (size_t i = 2; i < tokens.size(); ++i) {
            if (starts_with(tokens[i], "reply_to=") ||
                starts_with(tokens[i], "correlation_id=")) {
                keyword_start = i;
                break;
            }
        }

        std::string payload;
        for (size_t i = 2; i < keyword_start; ++i) {
            if (!payload.empty()) payload += ' ';
            payload.append(tokens[i].data(), tokens[i].size());
        }
        if (payload.empty()) throw ProtocolError("BAD_ARGS", "PUBLISH: empty payload");
        cmd.payload = std::move(payload);

        for (size_t i = keyword_start; i < tokens.size(); ++i) {
            std::string_view t = tokens[i];
            if (starts_with(t, "reply_to=")) {
                if (!cmd.reply_to.empty()) throw ProtocolError("BAD_ARGS", "PUBLISH: duplicate reply_to");
                cmd.reply_to = std::string(t.substr(9));
                if (cmd.reply_to.empty()) throw ProtocolError("BAD_ARGS", "PUBLISH: empty reply_to");
            } else if (starts_with(t, "correlation_id=")) {
                if (!cmd.correlation_id.empty()) throw ProtocolError("BAD_ARGS", "PUBLISH: duplicate correlation_id");
                cmd.correlation_id = std::string(t.substr(15));
                if (cmd.correlation_id.empty()) throw ProtocolError("BAD_ARGS", "PUBLISH: empty correlation_id");
            } else {
                throw ProtocolError("BAD_ARGS", "PUBLISH: unexpected token after keywords: '" + std::string(t) + "'");
            }
        }
    } else if (verb == "ACK") {
        if (tokens.size() != 2) throw ProtocolError("BAD_ARGS", "ACK: expected 1 argument");
        cmd.type       = CommandType::Ack;
        cmd.message_id = parse_uint64(tokens[1], "ACK");
    } else if (verb == "STATS") {
        if (tokens.size() != 1) throw ProtocolError("BAD_ARGS", "STATS: takes no arguments");
        cmd.type = CommandType::Stats;
    } else if (verb == "DISCONNECT") {
        if (tokens.size() != 1) throw ProtocolError("BAD_ARGS", "DISCONNECT: takes no arguments");
        cmd.type = CommandType::Disconnect;
    } else {
        throw ProtocolError("BAD_COMMAND", "unknown command: '" + verb + "'");
    }

    return cmd;
}

std::string format_ok() { return "OK"; }

std::string format_error(const std::string& code, const std::string& text) {
    return "ERROR " + code + " " + text;
}

std::string format_message(uint64_t id,
                           const std::string& topic,
                           const std::string& payload,
                           const std::string& reply_to,
                           const std::string& correlation_id) {
    std::string s = "MESSAGE ";
    s += std::to_string(id);
    s += ' ';
    s += topic;
    s += ' ';
    s += payload;
    if (!reply_to.empty()) {
        s += " reply_to=";
        s += reply_to;
    }
    if (!correlation_id.empty()) {
        s += " correlation_id=";
        s += correlation_id;
    }
    return s;
}
