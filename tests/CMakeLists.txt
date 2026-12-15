set(CMAKE_FOLDER "p2p/tests")

add_executable(p2p_socket_dispatch
  socket_dispatch.cc
)
target_link_libraries(p2p_socket_dispatch PRIVATE
  P2P::core
)
add_test(
  NAME p2p_socket_dispatch
  COMMAND p2p_socket_dispatch
)

add_executable(p2p_m2
  m2.cc
)
target_link_libraries(p2p_m2 PRIVATE
  P2P::nat
)
add_test(
  NAME p2p_m2
  COMMAND p2p_m2
)
set_tests_properties(p2p_m2 PROPERTIES
  TIMEOUT 45
)

add_executable(p2p_m1_contracts
  m1_contracts.cc
)
target_link_libraries(p2p_m1_contracts PRIVATE
  P2P::core
)
add_test(
  NAME p2p_m1_contracts
  COMMAND p2p_m1_contracts
)
set_tests_properties(p2p_m1_contracts PROPERTIES
  TIMEOUT 30
)

add_executable(p2p_m1_io
  m1_io.cc
)
target_link_libraries(p2p_m1_io PRIVATE
  P2P::core
)
add_test(
  NAME p2p_m1_io
  COMMAND p2p_m1_io
)
set_tests_properties(p2p_m1_io PROPERTIES
  TIMEOUT 30
)

# Compile public P2P headers individually to catch missing includes.
set(p2p_headers
  p2p.h
  p2p/core/ids.h
  p2p/core/error.h
  p2p/core/network_context.h
  p2p/core/channel_options.h
  p2p/core/shared_udp_socket.h
  p2p/core/transport_channel.h
  p2p/stun/stun.h
  p2p/nat/nat_detector.h
)
set(header_sources)
foreach(header IN LISTS
  p2p_headers
)
  string(REPLACE "/" "_" name "${header}")
  set(source "${CMAKE_CURRENT_BINARY_DIR}/${name}.cc")
  file(GENERATE
    OUTPUT "${source}"
    CONTENT "#include \"${header}\"\n"
  )
  list(APPEND header_sources "${source}")
endforeach()

add_library(p2p_public_headers OBJECT
  ${header_sources}
)
target_link_libraries(p2p_public_headers PRIVATE
  P2P::core
)
