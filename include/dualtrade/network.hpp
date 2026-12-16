#pragma once

#include "market.hpp"
#include <functional>
#include <memory>
#include <utility>
#include <vector>

namespace dt {
struct Request {
    std::string method, path, body;
    std::vector<std::pair<std::string, std::string>> headers;
    explicit Request(std::string target, std::string verb = "GET", std::string data = {})
        : method(std::move(verb)), path(std::move(target)), body(std::move(data)) {}
};
struct Reply {
    unsigned status;
    std::string body;
};
struct Transport {
    // Offline test doubles can be unbound. A network session must identify its protocol.
    virtual const ExchangeOps* bound_exchange() const noexcept { return nullptr; }
    virtual Reply send(const Request&) = 0;
    virtual ~Transport() = default;
};

// One owner per market. Requests on this connection are always serialized.
class Https final : public Transport {
    struct Session;
    std::unique_ptr<Session> session_;
public:
    explicit Https(const Market&);
    ~Https() override;
    const ExchangeOps* bound_exchange() const noexcept override;
    Reply send(const Request&) override;
};

// Return false from the callback to stop. A reconnect starts a new sequence epoch.
using OnQuote = std::function<bool(const Quote&)>;
void stream(const Market&, const OnQuote&, unsigned retries = 2, unsigned sources = 1);
} // namespace dt
