cmake_minimum_required(VERSION 3.20)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  project(CodexAgentCpp LANGUAGES CXX)
  include(CTest)
endif()

# Standard C++ only: dynamic loading and event-loop scheduling are platform
# adapters. Building this target does not require Qt, Rust or a model service.
add_library(codex_agent_cpp STATIC src/Credentials.cpp src/Runtime.cpp)
target_compile_features(codex_agent_cpp PUBLIC cxx_std_17)
target_include_directories(codex_agent_cpp PUBLIC include ../codex-rs/maichat-agent/include)
set_target_properties(codex_agent_cpp PROPERTIES POSITION_INDEPENDENT_CODE ON)

if(BUILD_TESTING)
  find_package(Threads REQUIRED)
  add_executable(codex_agent_cpp_test tests/RuntimeTest.cpp)
  target_link_libraries(codex_agent_cpp_test PRIVATE codex_agent_cpp Threads::Threads)
  add_test(NAME codex_agent_cpp_test COMMAND codex_agent_cpp_test)
endif()
