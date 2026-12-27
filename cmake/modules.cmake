# Offline modules use production headers. Build the same source manifest
# again for loopback with its own policies, never reusing production objects.
option(DUALTRADE_DOM_ONLY "Use the DOM decoder for all market frames" OFF)
add_library(dt_options INTERFACE)
target_include_directories(dt_options INTERFACE include)
target_link_libraries(dt_options INTERFACE Boost::json OpenSSL::Crypto Threads::Threads)
if(DUALTRADE_DOM_ONLY)
  target_compile_definitions(dt_options INTERFACE DT_DOM_ONLY)
endif()

add_library(trading STATIC)
target_link_libraries(trading PUBLIC dt_options)
function(dt_module target)
  add_library(${target} OBJECT ${ARGN})
  target_include_directories(${target} PRIVATE src)
  target_link_libraries(${target} PRIVATE dt_options)
  target_sources(trading PRIVATE $<TARGET_OBJECTS:${target}>)
  set(DT_OFFLINE_SOURCES ${DT_OFFLINE_SOURCES} ${ARGN} PARENT_SCOPE)
endfunction()

dt_module(dt_core src/core/amount.cpp)
dt_module(dt_market src/market/depth.cpp)
dt_module(dt_oms src/trading/manager.cpp src/trading/position.cpp src/trading/order_factory.cpp)
dt_module(dt_risk src/risk/risk.cpp src/risk/lane_risk.cpp)
dt_module(dt_strategy src/trading/algo/parent.cpp src/infra/storage/record.cpp)
dt_module(dt_simulation src/simulation/matching.cpp)
dt_module(dt_runtime src/runtime/runner.cpp src/infra/metrics/latency.cpp src/infra/storage/journal.cpp)
dt_module(dt_adapter_binance src/adapters/binance/binance.cpp)
dt_module(dt_adapter_okx
  src/adapters/okx/okx.cpp src/adapters/okx/okx_depth.cpp
  src/adapters/okx/okx_recovery.cpp src/adapters/okx/ws_orders.cpp)

# Registry and protocol dispatch join the offline modules at this boundary.
set(dispatch_sources src/market/market.cpp src/trading/gateway.cpp src/adapters/orders.cpp src/adapters/wire.cpp)
target_sources(trading PRIVATE ${dispatch_sources})
target_include_directories(trading PRIVATE src)
list(APPEND DT_OFFLINE_SOURCES ${dispatch_sources})

add_library(network
  src/runtime/control.cpp src/runtime/strategy_run.cpp
  src/infra/network/http.cpp src/infra/network/stream.cpp
  src/adapters/okx/strategy_private.cpp src/adapters/okx/okx_strategy.cpp
  src/adapters/okx/multi.cpp src/adapters/okx/shadow.cpp src/adapters/okx/ws_cycle.cpp
  src/adapters/okx/okx_stream.cpp src/adapters/okx/okx_group.cpp)
target_include_directories(network PRIVATE src)
target_link_libraries(network PUBLIC trading OpenSSL::SSL)
