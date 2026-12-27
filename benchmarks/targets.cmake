foreach(target IN ITEMS bench oms_bench strategy_bench quota_bench tick_bench burst_bench
                        ws_bench cancel_bench depth_bench queue_bench)
  add_executable(${target} benchmarks/${target}.cpp)
  target_include_directories(${target} PRIVATE src tests)
  if(target STREQUAL "queue_bench")
    target_link_libraries(${target} PRIVATE network)
  else()
    target_link_libraries(${target} PRIVATE trading)
  endif()
endforeach()

# Optional local transport probe.
add_executable(ws_initiation EXCLUDE_FROM_ALL benchmarks/ws_initiation.cpp)
target_include_directories(ws_initiation PRIVATE src)
target_link_libraries(ws_initiation PRIVATE network)
