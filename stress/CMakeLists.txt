add_executable(capture_public capture.cpp)
target_include_directories(capture_public PRIVATE ../src)
target_link_libraries(capture_public PRIVATE network)
