set(CMAKE_FOLDER "p2p/examples")

add_executable(nat_detect
  nat_detect/main.cc
)
target_link_libraries(nat_detect PRIVATE
  P2P::nat
)
if(WIN32)
  target_link_libraries(nat_detect PRIVATE
    dnsapi
  )
else()
  target_link_libraries(nat_detect PRIVATE
    resolv
  )
endif()

add_executable(stun_server
  stun_server/main.cc
)
target_link_libraries(stun_server PRIVATE
  P2P::stun
)

add_executable(p2p_m1_network_example
  m1_network.cc
)
target_link_libraries(p2p_m1_network_example PRIVATE
  P2P::core
)
if(BUILD_TESTING)
  add_test(
    NAME p2p_m1_network_example
    COMMAND p2p_m1_network_example
  )
  set_tests_properties(p2p_m1_network_example PROPERTIES
    TIMEOUT 15
  )
endif()
