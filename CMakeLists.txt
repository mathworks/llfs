##=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++
#
# Part of the LLFS Project, under Apache License v2.0.
# See https:#www.apache.org/licenses/LICENSE-2.0 for license information.
# SPDX short identifier: Apache-2.0
#
#+++++++++++-+-+--+----- --- -- -  -  -   -

cmake_minimum_required(VERSION 3.20)
project(llfs CXX)

include(${COR_CMAKE_INCLUDE_DIR}/common.cmake)
include(${CMAKE_BINARY_DIR}/conan_find_requirements.cmake)

#==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
# Disable link-time optimization.  (Breaks Apple Silicon and Windows builds)
#
set(CMAKE_INTERPROCEDURAL_OPTIMIZATION FALSE)

#==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
# Do not attempt to set/fix rpath for binaries.
#
set(CMAKE_SKIP_INSTALL_RPATH TRUE)

# Turn off terminal color codes in gcc.
#
if ("${CMAKE_SYSTEM_NAME}" STREQUAL "Linux")
    add_definitions("-fno-diagnostics-color")
endif()

# Configuration macros for Boost.
#
add_compile_definitions(BOOST_ERROR_CODE_HEADER_ONLY)
if ("${CMAKE_SYSTEM_NAME}" STREQUAL "Linux")
    add_compile_definitions(BOOST_STACKTRACE_USE_BACKTRACE)
endif()

# Configure MSVC.
#
if ("${CMAKE_SYSTEM_NAME}" STREQUAL "Windows")
  add_compile_definitions("-D_ENABLE_EXTENDED_ALIGNED_STORAGE")
endif()

# liburing/2.1 Conan package conflicts with linux system headers, but
# defining this macro resolves the conflict.
#
add_compile_definitions(_BITS_UIO_EXT_H=1)

#==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -               
if (APPLE)
  set(BACKTRACE_DEPENDENCY "")
elseif ("${CMAKE_SYSTEM_NAME}" STREQUAL "Windows")
  set(BACKTRACE_DEPENDENCY "")
elseif ("${CMAKE_SYSTEM_NAME}" STREQUAL "Linux")
  set(BACKTRACE_DEPENDENCY "backtrace")
endif()

include_directories(${GTest_INCLUDE_DIRS})

# Configure Google Logging.
#
add_compile_definitions(GLOG_CUSTOM_PREFIX_SUPPORT=1)

add_custom_target(RunAllLibTests)

add_subdirectory(src)
