set(CMAKE_FOLDER "p2p/tests")

add_executable(p2p_signalling_test signalling.cc)
target_link_libraries(p2p_signalling_test PRIVATE P2P::signalling)
add_test(NAME p2p_signalling_test COMMAND p2p_signalling_test)

add_executable(p2p_m3 m3.cc)
target_link_libraries(p2p_m3 PRIVATE P2P::agent)
add_test(NAME p2p_m3 COMMAND p2p_m3)
set_tests_properties(p2p_m3 PROPERTIES TIMEOUT 30)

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
add_executable(p2p_peer_conn peer_conn.cc)
target_link_libraries(p2p_peer_conn PRIVATE P2P::p2p)
add_test(NAME p2p_peer_conn COMMAND p2p_peer_conn)
set_tests_properties(p2p_peer_conn PROPERTIES TIMEOUT 20)

set(p2p_headers
  p2p/peer_conn.h
  p2p.h
  p2p/agent/agent.h
  p2p/agent/traversal_task_manager.h
  p2p/agent/traversal_task.h
  p2p/direct/direct_connector.h
  p2p/nat/nat_collector.h
  p2p/nat/nat_types.h
  p2p/core/address.h
  p2p/core/candidate.h
  p2p/signalling/messages.h
  p2p/signalling/codec.h
  p2p/signalling/signalling.h
  p2p/punch/punch_policy.h
  p2p/punch/punch_context.h
  p2p/punch/punch_mapping.h
  p2p/punch/punch_client.h
  p2p/punch/punch_connector.h
  p2p/punch/punch_listener.h
  p2p/punch/punch_server.h
  p2p/punch/punch_types.h
  p2p/socket_pool/socket_pool.h
  p2p/core/handshake.h
  p2p/core/context.h
  p2p/punch/punch_round.h
  p2p/punch/sym_punch_lock.h
  p2p/punch/algorithms/algorithms.h
  p2p/punch/punch_validator.h
  p2p/core/ids.h
  p2p/core/error.h
  p2p/core/shared_udp_socket.h
  p2p/core/transport_channel.h
  p2p/stun/stun.h
  p2p/stun/stun_server.h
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
