add_executable(capture_public capture.cpp)
target_include_directories(capture_public PRIVATE ../src)
target_link_libraries(capture_public PRIVATE network)

add_executable(mock_exchange mock_exchange.cpp rest.cpp)
target_include_directories(mock_exchange PRIVATE ../src)
target_link_libraries(mock_exchange PRIVATE trading OpenSSL::SSL)
add_executable(mock_rules_test venue_test.cpp rest.cpp)
target_include_directories(mock_rules_test PRIVATE ../src)
target_link_libraries(mock_rules_test PRIVATE trading)

# Build every policy-dependent translation unit again. No object sharing,
# public network transport, CLI entry points, or credential loaders.
get_target_property(core trading SOURCES)
list(TRANSFORM core PREPEND "../")
add_library(loopback STATIC ${core} ../src/strategy_private.cpp ../src/http.cpp ../src/okx_group.cpp)
target_compile_definitions(loopback PUBLIC DT_BUILD_LOOPBACK)
target_include_directories(loopback PUBLIC . ../include ../src)
target_link_libraries(loopback PUBLIC Boost::json OpenSSL::SSL Threads::Threads)
add_executable(dualtrade_stress client.cpp)
target_link_libraries(dualtrade_stress PRIVATE loopback)
