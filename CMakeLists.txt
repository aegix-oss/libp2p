cmake_minimum_required(VERSION 3.24)
project(P2P
  VERSION 0.1.0
  LANGUAGES CXX
)

set_property(GLOBAL PROPERTY USE_FOLDERS ON)
set_property(GLOBAL PROPERTY PREDEFINED_TARGETS_FOLDER "cmake")
include(CTest)

option(P2P_BUILD_EXAMPLES "Build integration examples" ON)

# Prefer the target supplied by the parent project.
if(NOT TARGET base::base AND NOT TARGET base)
  include(cmake/base.cmake)
endif()

if(TARGET base::base)
  set(p2p_base_target base::base)
else()
  set(p2p_base_target base)
endif()

# Higher-level modules depend on the independent foundation in one direction.
set(CMAKE_NO_SYSTEM_FROM_IMPORTED ON)
add_library(p2p_core STATIC
  p2p/core/ids.cc
  p2p/core/network_context.cc
  p2p/core/shared_udp_socket.cc
  p2p/core/transport_channel.cc
)
add_library(P2P::core ALIAS p2p_core)
set_target_properties(p2p_core PROPERTIES
  FOLDER "p2p"
)
target_link_libraries(p2p_core PUBLIC
  ${p2p_base_target}
)
# Keep the selected dependency ahead of any checkout under the project root.
target_include_directories(p2p_core PUBLIC
  "$<TARGET_PROPERTY:${p2p_base_target},INTERFACE_INCLUDE_DIRECTORIES>"
  ${CMAKE_CURRENT_SOURCE_DIR}
)

add_library(p2p_stun STATIC
  p2p/stun/codec.cc
  p2p/stun/stun.cc
)
target_link_libraries(p2p_stun PUBLIC
  P2P::core
)

add_library(p2p_nat STATIC
  p2p/nat/nat_detector.cc
)
target_link_libraries(p2p_nat PUBLIC
  p2p_stun
)

foreach(module IN ITEMS
  stun
  nat
)
  add_library(P2P::${module} ALIAS p2p_${module})
  set_target_properties(p2p_${module} PROPERTIES
    FOLDER p2p
  )
endforeach()

if(BUILD_TESTING)
  add_subdirectory(tests)
endif()
if(P2P_BUILD_EXAMPLES)
  add_subdirectory(examples)
endif()
