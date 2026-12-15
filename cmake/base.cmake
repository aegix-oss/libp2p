include_guard(DIRECTORY)
include(FetchContent)

option(BASE_ENABLE_COROUTINES "Enable corral-backed coroutine APIs" ON)
option(BASE_BUILD_TESTS "Build standalone base contract tests" OFF)
if(NOT BASE_ENABLE_COROUTINES)
  message(FATAL_ERROR
    "P2P requires BASE_ENABLE_COROUTINES=ON; configure base separately for callback-only use"
  )
endif()

# Upstream exposes its parent as the include root for <base/...> headers.
FetchContent_Declare(base
  GIT_REPOSITORY https://github.com/aegix-oss/base.git
  GIT_TAG 1a94845c2f0d63af54c8b0d04455833c42d598aa
  SOURCE_DIR "${FETCHCONTENT_BASE_DIR}/base"
)
FetchContent_MakeAvailable(base)
