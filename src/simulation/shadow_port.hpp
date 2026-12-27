#pragma once
#include "dualtrade/strategy.hpp"
#include "dualtrade/ws_orders.hpp"
namespace dt::strategy {
class ShadowPort {
    WsOrderCodec codec_;
    WsFrame buffer_;
public:
    static constexpr bool shadow=true,paper=false;
    ShadowPort(const Market& m,const Rules& r):codec_(m,r) {}
    Block place(const Order& order,const Quote&) noexcept {
        codec_.encode(buffer_,Action::place,order,now_ms());
        return Block::none;
    }
    Block cancel(const Order&) noexcept {return Block::invalid;}
    std::string_view bytes() const noexcept {return {buffer_.data(),buffer_.size()};}
};
static_assert(ExecutionPort<ShadowPort>);
} // namespace dt::strategy
