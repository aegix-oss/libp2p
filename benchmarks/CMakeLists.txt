add_executable(p2p_cpu_benchmark
  cpu_benchmark.cc
)
target_link_libraries(p2p_cpu_benchmark PRIVATE Base::base)
set_target_properties(p2p_cpu_benchmark PROPERTIES FOLDER "benchmarks")
target_compile_definitions(p2p_cpu_benchmark PRIVATE P2P_BENCHMARK_ASIO)
