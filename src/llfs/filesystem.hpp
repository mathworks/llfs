//#=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++
//
// Part of the LLFS Project, under Apache License v2.0.
// See https://www.apache.org/licenses/LICENSE-2.0 for license information.
// SPDX short identifier: Apache-2.0
//
//+++++++++++-+-+--+----- --- -- -  -  -   -

// Utilities for dealing with the OS filesystem.
//
#pragma once
#ifndef LLFS_FILESYSTEM_HPP
#define LLFS_FILESYSTEM_HPP

#include <llfs/buffer.hpp>
#include <llfs/int_types.hpp>
#include <llfs/status.hpp>

#include <batteries/syscall_retry.hpp>
#include <batteries/typed_args.hpp>

#include <filesystem>
#include <string_view>

#if BATT_PLATFORM_IS_WINDOWS
#include <windows.h>
#endif

namespace llfs {

BATT_STRONG_TYPEDEF(bool, OpenForCreate);
BATT_STRONG_TYPEDEF(bool, OpenForRead);
BATT_STRONG_TYPEDEF(bool, OpenForWrite);
BATT_STRONG_TYPEDEF(bool, OpenForAppend);
BATT_STRONG_TYPEDEF(bool, OpenRawIO);

namespace detail {

int build_open_flags(OpenForRead open_for_read, OpenForWrite open_for_write,
                     OpenForAppend open_for_append, OpenRawIO open_raw_io,
                     OpenForCreate open_for_create) noexcept;

//+++++++++++-+-+--+----- --- -- -  -  -   -
#if BATT_PLATFORM_IS_WINDOWS

void init_overlapped_offset(OVERLAPPED* p_out, u64 offset) noexcept;

Status status_from_win32_retval(bool success) noexcept;

LARGE_INTEGER large_int_from(u64 i) noexcept;

StatusOr<HANDLE> handle_from_fd(int fd) noexcept;

#endif  // BATT_PLATFORM_IS_WINDOWS
//+++++++++++-+-+--+----- --- -- -  -  -   -

}  // namespace detail

/** \brief Wrapper for all calls to system open; this allows us to track open file descriptors and
 * where they were opened, to detect leaks.
 */
int system_open2(const char* path, int flags);

/** \brief Wrapper for all calls to system open; this allows us to track open file descriptors and
 * where they were opened, to detect leaks.
 */
int system_open3(const char* path, int flags, int mode);

template <typename... Flags>
StatusOr<int> open_file_with_flags(std::string_view file_name, Flags&&... flag_args) noexcept
{
  const int flags = detail::build_open_flags(
      batt::get_typed_arg(OpenForRead{true}, BATT_FORWARD(flag_args)...),
      batt::get_typed_arg(OpenForWrite{true}, BATT_FORWARD(flag_args)...),
      batt::get_typed_arg(OpenForAppend{true}, BATT_FORWARD(flag_args)...),
      batt::get_typed_arg(OpenRawIO{false}, BATT_FORWARD(flag_args)...),
      batt::get_typed_arg(OpenForCreate{false}, BATT_FORWARD(flag_args)...));

  const int fd = batt::syscall_retry([&] {
    return system_open2(std::string(file_name).c_str(), flags);
  });

  BATT_REQUIRE_OK(batt::status_from_retval(fd));

  return fd;
}

StatusOr<int> open_file_read_only(std::string_view file_name,
                                  OpenRawIO open_raw_io = OpenRawIO{false});

StatusOr<int> open_file_read_write(std::string_view file_name,
                                   OpenForAppend open_for_append = OpenForAppend{true},
                                   OpenRawIO open_raw_io = OpenRawIO{false});

StatusOr<int> create_file_read_write(std::string_view file_name,
                                     OpenForAppend open_for_append = OpenForAppend{true});

Status truncate_file(std::string_view file_name, u64 size);

Status truncate_fd(int fd, u64 size);

StatusOr<ConstBuffer> read_file(std::string_view file_name, MutableBuffer buffer, u64 offset = 0);

StatusOr<ConstBuffer> read_fd(int fd, MutableBuffer buffer, u64 offset);

Status write_fd(int fd, ConstBuffer buffer, u64 offset);

Status close_fd(int fd);

Status delete_file(std::string_view file_name);

StatusOr<i64> sizeof_file(std::string_view file_name);

StatusOr<i64> sizeof_fd(int fd);

BATT_STRONG_TYPEDEF(i32, EnableFileFlags);
BATT_STRONG_TYPEDEF(i32, DisableFileFlags);

StatusOr<i32> get_fd_flags(int fd);

Status set_fd_flags(int fd, i32 flags);

Status update_fd_flags(int fd, EnableFileFlags enable_flags, DisableFileFlags disable_flags);

StatusOr<i32> get_file_status_flags(int fd);

Status set_file_status_flags(int fd, i32 flags);

Status update_file_status_flags(int fd, EnableFileFlags enable_flags,
                                DisableFileFlags disable_flags);

Status enable_raw_io_fd(int fd, bool enabled = true);

Status file_sync_fd(int fd);

Status file_sync_data_fd(int fd);

}  // namespace llfs

#endif  // LLFS_FILESYSTEM_HPP
