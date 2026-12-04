//#=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++
//
// Part of the LLFS Project, under Apache License v2.0.
// See https://www.apache.org/licenses/LICENSE-2.0 for license information.
// SPDX short identifier: Apache-2.0
//
//+++++++++++-+-+--+----- --- -- -  -  -   -

#include <llfs/filesystem.hpp>
//

#include <llfs/track_fds.hpp>

#include <batteries/config.hpp>
#include <batteries/finally.hpp>
#include <batteries/syscall_retry.hpp>

#if BATT_PLATFORM_IS_LINUX
#include <sys/types.h>
#include <unistd.h>
#endif

#if BATT_PLATFORM_IS_WINDOWS
#include <errhandlingapi.h>
#include <fcntl.h>
#include <fileapi.h>
#include <io.h>
#endif

namespace llfs {

using ::batt::syscall_retry;

namespace {

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
int default_create_mode_for_system() noexcept
{
#if BATT_PLATFORM_IS_LINUX
  return 0644;
#elif BATT_PLATFORM_IS_WINDOWS
  return _S_IREAD | _S_IWRITE;
#else
#error Define default file creation mode for your platform!
#endif
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
int platform_close_file(int fd) noexcept
{
#if BATT_PLATFORM_IS_LINUX
  return syscall_retry([&] {
    return ::close(*fd);
  });

#elif BATT_PLATFORM_IS_WINDOWS
  return _close(fd);

#else
#error Define for your platform!
#endif
}

}  // namespace

namespace detail {

#if BATT_PLATFORM_IS_WINDOWS
//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
void init_overlapped_offset(OVERLAPPED* p_out, u64 offset) noexcept
{
  std::memset(p_out, 0, sizeof(OVERLAPPED));
  p_out->Offset = offset & 0xffffffffull;
  p_out->OffsetHigh = (offset >> 32) & 0xffffffffull;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status status_from_win32_retval(bool success) noexcept
{
  if (!success) {
    return batt::status_from_last_error(::GetLastError());
  }
  return OkStatus();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
LARGE_INTEGER large_int_from(u64 i) noexcept
{
  LARGE_INTEGER l;
  l.u.LowPart = i & 0xffffffffull;
  l.u.HighPart = (i >> 32) & 0xffffffffull;
  return l;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<HANDLE> handle_from_fd(int fd) noexcept
{
  const HANDLE handle = (HANDLE)_get_osfhandle(fd);
  if (handle == INVALID_HANDLE_VALUE || handle == (HANDLE)(-2)) {
    return {batt::StatusCode::kInvalidArgument};
  }
  return {handle};
}

#endif  // BATT_PLATFORM_IS_WINDOWS

}  // namespace detail

namespace {
//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<usize> platform_read_file(int fd, const MutableBuffer& buffer, u64 offset) noexcept
{
  //+++++++++++-+-+--+----- --- -- -  -  -   -
#if BATT_PLATFORM_IS_LINUX

  const auto bytes_read = syscall_retry([&] {
    return ::pread(fd, buffer.data(), buffer.size(), offset);
  });
  BATT_REQUIRE_OK(batt::status_from_retval(bytes_read));
  return bytes_read;

  //+++++++++++-+-+--+----- --- -- -  -  -   -
#elif BATT_PLATFORM_IS_WINDOWS

  BATT_ASSIGN_OK_RESULT(const HANDLE handle, detail::handle_from_fd(fd));
  DWORD bytes_read = 0;
  OVERLAPPED opts;
  detail::init_overlapped_offset(&opts, offset);
  BATT_REQUIRE_OK(detail::status_from_win32_retval(
      ::ReadFile(handle, buffer.data(), buffer.size(), &bytes_read, &opts)));
  return {static_cast<usize>(bytes_read)};

  //+++++++++++-+-+--+----- --- -- -  -  -   -
#else
#error Define for your platform!
#endif
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<usize> platform_write_file(int fd, const ConstBuffer& buffer, u64 offset) noexcept
{
  //+++++++++++-+-+--+----- --- -- -  -  -   -
#if BATT_PLATFORM_IS_LINUX

  const auto bytes_written = syscall_retry([&] {
    return ::pwrite(fd, buffer.data(), buffer.size(), offset);
  });
  BATT_REQUIRE_OK(batt::status_from_retval(bytes_written));
  return bytes_written;

  //+++++++++++-+-+--+----- --- -- -  -  -   -
#elif BATT_PLATFORM_IS_WINDOWS

  BATT_ASSIGN_OK_RESULT(const HANDLE handle, detail::handle_from_fd(fd));
  DWORD bytes_written = 0;
  OVERLAPPED opts;
  detail::init_overlapped_offset(&opts, offset);
  BATT_REQUIRE_OK(detail::status_from_win32_retval(
      ::WriteFile(handle, buffer.data(), buffer.size(), &bytes_written, &opts)));
  return {static_cast<usize>(bytes_written)};

  //+++++++++++-+-+--+----- --- -- -  -  -   -
#else
#error Define for your platform!
#endif
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status platform_set_file_size(int fd, u64 new_size) noexcept
{
  //+++++++++++-+-+--+----- --- -- -  -  -   -
#if BATT_PLATFORM_IS_LINUX

  BATT_REQUIRE_OK(truncate_fd(fd, size));

  const i64 post_size = syscall_retry([&] {
    return ::lseek(fd, 0, SEEK_END);
  });
  BATT_REQUIRE_OK(batt::status_from_retval(post_size));
  BATT_CHECK_EQ(post_size, (i64)new_size);

  return OkStatus();

  //+++++++++++-+-+--+----- --- -- -  -  -   -
#elif BATT_PLATFORM_IS_WINDOWS

  BATT_ASSIGN_OK_RESULT(const HANDLE handle, detail::handle_from_fd(fd));
  BATT_REQUIRE_OK(detail::status_from_win32_retval(
      ::SetFilePointerEx(handle, detail::large_int_from(new_size), nullptr, FILE_BEGIN)));
  BATT_REQUIRE_OK(detail::status_from_win32_retval(::SetEndOfFile(handle)));

  return OkStatus();

  //+++++++++++-+-+--+----- --- -- -  -  -   -
#else
#error Define for your platform!
#endif
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status platform_delete_file(const char* file_name) noexcept
{
  //+++++++++++-+-+--+----- --- -- -  -  -   -
#if BATT_PLATFORM_IS_LINUX

  return batt::status_from_retval(syscall_retry([&] {
    return ::unlink(file_name);
  }));

  //+++++++++++-+-+--+----- --- -- -  -  -   -
#elif BATT_PLATFORM_IS_WINDOWS

  return detail::status_from_win32_retval(::DeleteFile(file_name));

  //+++++++++++-+-+--+----- --- -- -  -  -   -
#else
#error Define for your platform!
#endif
}

}  //namespace

#if BATT_PLATFORM_IS_WINDOWS

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
DWORD desired_access_from_flags(int flags) noexcept
{
  DWORD result = 0;

  if ((flags & _O_RDWR) == _O_RDWR) {
    result |= (GENERIC_READ | GENERIC_WRITE);
  } else if ((flags & _O_RDONLY) == _O_RDONLY) {
    result |= GENERIC_READ;
  } else if ((flags & _O_WRONLY) == _O_WRONLY) {
    result |= GENERIC_WRITE;
  }

  return result;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
DWORD share_mode_from_flags(int flags [[maybe_unused]]) noexcept
{
  return FILE_SHARE_DELETE | FILE_SHARE_READ | FILE_SHARE_WRITE;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
DWORD creation_disposition_from_flags(int flags) noexcept
{
  if ((flags & (_O_CREAT | _O_EXCL | _O_TRUNC)) == (_O_CREAT | _O_EXCL | _O_TRUNC)) {
    return CREATE_NEW;
  }
  if ((flags & _O_CREAT) == _O_CREAT) {
    return CREATE_ALWAYS;
  }
  return OPEN_EXISTING;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
DWORD flags_and_attributes_from_flags(int flags) noexcept
{
  // TODO [tastolfi 2026-12-04] FILE_FLAG_NO_BUFFERING, FILE_FLAG_WRITE_THROUGH
  // TODO [tastolfi 2026-12-04] FILE_FLAG_SEQUENTIAL_SCAN?
  // TODO [tastolfi 2026-12-04] FILE_FLAG_RANDOM_ACCESS?

  return FILE_FLAG_OVERLAPPED | FILE_FLAG_POSIX_SEMANTICS;
}

#endif  // BATT_PLATFORM_IS_WINDOWS

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
int system_open2(const char* path, int flags)
{
  //+++++++++++-+-+--+----- --- -- -  -  -   -
#if BATT_PLATFORM_IS_LINUX
  return maybe_track_fd(::open(path, flags));

  //+++++++++++-+-+--+----- --- -- -  -  -   -
#elif BATT_PLATFORM_IS_WINDOWS
  const HANDLE handle = ::CreateFileA(path,                                    //
                                      desired_access_from_flags(flags),        //
                                      share_mode_from_flags(flags),            //
                                      /*security=*/nullptr,                    //
                                      creation_disposition_from_flags(flags),  //
                                      flags_and_attributes_from_flags(flags),  //
                                      /*template_file=*/nullptr);
  if (handle == nullptr) {
    LLFS_VLOG(1) << "CreateFileA failed:" << BATT_INSPECT_STR(path)
                 << BATT_INSPECT(batt::status_from_last_error(::GetLastError()));
    return -1;
  }
  return _open_osfhandle(reinterpret_cast<intptr_t>(handle), flags);

  //+++++++++++-+-+--+----- --- -- -  -  -   -
#else
#define Define system_open2 for your platform!
#endif
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
int system_open3(const char* path, int flags, int mode)
{
  //+++++++++++-+-+--+----- --- -- -  -  -   -
#if BATT_PLATFORM_IS_LINUX
  return maybe_track_fd(::open(path, flags, mode));

  //+++++++++++-+-+--+----- --- -- -  -  -   -
#elif BATT_PLATFORM_IS_WINDOWS
  const HANDLE handle = ::CreateFileA(path,                                    //
                                      desired_access_from_flags(flags),        //
                                      share_mode_from_flags(flags),            //
                                      /*security=*/nullptr,                    //
                                      creation_disposition_from_flags(flags),  //
                                      flags_and_attributes_from_flags(flags),  //
                                      /*template_file=*/nullptr);
  if (handle == nullptr) {
    LLFS_VLOG(1) << "CreateFileA failed:" << BATT_INSPECT_STR(path)
                 << BATT_INSPECT(batt::status_from_last_error(::GetLastError()));
    return -1;
  }
  return _open_osfhandle(reinterpret_cast<intptr_t>(handle), flags);

  //+++++++++++-+-+--+----- --- -- -  -  -   -
#else
#define Define system_open3 for your platform!
#endif
}

namespace detail {

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
int build_open_flags(OpenForRead open_for_read, OpenForWrite open_for_write,
                     OpenForAppend open_for_append, OpenRawIO open_raw_io,
                     OpenForCreate open_for_create) noexcept
{
  int flags = 0;

#if BATT_PLATFORM_IS_WINDOWS
  flags |= _O_BINARY;
#endif

  if (open_for_read && open_for_write) {
#if BATT_PLATFORM_IS_LINUX
    flags |= O_RDWR;
#elif BATT_PLATFORM_IS_WINDOWS
    flags |= _O_RDWR;
#else
#error Define for your platform!
#endif
  } else if (open_for_read) {
#if BATT_PLATFORM_IS_LINUX
    flags |= O_RDONLY;
#elif BATT_PLATFORM_IS_WINDOWS
    flags |= _O_RDONLY;
#else
#error Define for your platform!
#endif
  } else if (open_for_write) {
#if BATT_PLATFORM_IS_LINUX
    flags |= O_WRONLY;
#elif BATT_PLATFORM_IS_WINDOWS
    flags |= _O_WRONLY;
#else
#error Define for your platform!
#endif
  }

  if (open_for_write && open_for_append) {
#if BATT_PLATFORM_IS_LINUX
    flags |= O_APPEND;
#elif BATT_PLATFORM_IS_WINDOWS
    flags |= _O_APPEND;
#else
#error Define for your platform!
#endif
  }

  if (open_raw_io) {
#ifdef LLFS_PLATFORM_IS_LINUX
    flags |= O_DIRECT | O_SYNC;
#else
    LLFS_LOG_WARNING() << "open_raw_io only supported on Linux!";
#endif
  }

  if (open_for_create) {
#if BATT_PLATFORM_IS_LINUX
    flags |= O_CREAT | O_EXCL | O_TRUNC;
#elif BATT_PLATFORM_IS_WINDOWS
    flags |= _O_CREAT | _O_EXCL | _O_TRUNC;
#else
#error Define for your platform!
#endif
  }

  return flags;
}

}  // namespace detail

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<int> open_file_read_only(std::string_view file_name, OpenRawIO open_raw_io)
{
  int flags = detail::build_open_flags(OpenForRead{true},     //
                                       OpenForWrite{false},   //
                                       OpenForAppend{false},  //
                                       open_raw_io,           //
                                       OpenForCreate{false});

  const int fd = syscall_retry([&] {
    return system_open2(std::string(file_name).c_str(), flags);
  });

  BATT_REQUIRE_OK(batt::status_from_retval(fd));

  return fd;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<int> open_file_read_write(std::string_view file_name, OpenForAppend open_for_append,
                                   OpenRawIO open_raw_io)
{
  int flags = detail::build_open_flags(OpenForRead{true},   //
                                       OpenForWrite{true},  //
                                       open_for_append,     //
                                       open_raw_io,         //
                                       OpenForCreate{false});

  const int fd = syscall_retry([&] {
    return system_open2(std::string(file_name).c_str(), flags);
  });
  BATT_REQUIRE_OK(batt::status_from_retval(fd));

  return fd;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<int> create_file_read_write(std::string_view file_name, OpenForAppend open_for_append)
{
  int flags = detail::build_open_flags(OpenForRead{true},     //
                                       OpenForWrite{true},    //
                                       open_for_append,       //
                                       OpenRawIO{false},      //
                                       OpenForCreate{true});  //

  const int fd = syscall_retry([&] {
    return system_open3(std::string(file_name).c_str(), flags, default_create_mode_for_system());
  });
  BATT_REQUIRE_OK(batt::status_from_retval(fd));

  return fd;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status truncate_file(std::string_view file_name, u64 size)
{
#if BATT_PLATFORM_IS_LINUX
  const int flags = O_RDWR | O_CREAT;
#elif BATT_PLATFORM_IS_WINDOWS
  const int flags = _O_RDWR | _O_CREAT;
#else
#error Define for your platform!
#endif

  const int fd = syscall_retry([&] {
    return system_open3(std::string(file_name).c_str(), flags, default_create_mode_for_system());
  });
  BATT_REQUIRE_OK(batt::status_from_retval(fd));

  auto close_fd = batt::finally([&] {
    platform_close_file(fd);
  });

  BATT_REQUIRE_OK(platform_set_file_size(fd, size));

  return OkStatus();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status truncate_fd(int fd, u64 size)
{
  BATT_REQUIRE_OK(platform_set_file_size(fd, size));

  return OkStatus();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<ConstBuffer> read_file(std::string_view file_name, MutableBuffer buffer, u64 offset)
{
  StatusOr<int> fd = open_file_read_only(file_name);
  BATT_REQUIRE_OK(fd);

  // Don't leak the file descriptor!
  //
  auto closer = batt::finally([fd] {
    platform_close_file(*fd);
  });

  return read_fd(*fd, buffer, offset);
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<ConstBuffer> read_fd(int fd, MutableBuffer buffer, u64 offset)
{
  ConstBuffer contents{buffer.data(), /*size=*/0};
  while (buffer.size() > 0) {
    BATT_ASSIGN_OK_RESULT(auto bytes_read, platform_read_file(fd, buffer, offset));

    // Detect end-of-file.
    //
    if (bytes_read == 0) {
      break;
    }

    contents = ConstBuffer{contents.data(), contents.size() + bytes_read};
    buffer += bytes_read;
    offset += bytes_read;
  }

  return contents;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status write_fd(int fd, ConstBuffer buffer, u64 offset)
{
  while (buffer.size() > 0) {
    BATT_ASSIGN_OK_RESULT(auto bytes_written, platform_write_file(fd, buffer, offset));

    // Something has gone wrong...
    //
    if (bytes_written == 0) {
      break;
    }

    buffer += bytes_written;
    offset += bytes_written;
  }

  return batt::OkStatus();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status close_fd(int fd)
{
  const int retval = platform_close_file(fd);
  return batt::status_from_retval(retval);
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status delete_file(std::string_view file_name)
{
  return platform_delete_file(std::string(file_name).c_str());
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<i64> sizeof_file(std::string_view file_name)
{
  StatusOr<int> fd = open_file_read_only(file_name);
  BATT_REQUIRE_OK(fd);

  const auto close_fd = batt::finally([fd] {
    platform_close_file(*fd);
  });

  return sizeof_fd(*fd);
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<i64> sizeof_fd(int fd)
{
  const auto original = syscall_retry([&] {
    return ::lseek(fd, 0, SEEK_CUR);
  });

  BATT_REQUIRE_OK(batt::status_from_retval(original));

  const auto retval = syscall_retry([&] {
    return ::lseek(fd, 0, SEEK_END);
  });

  BATT_REQUIRE_OK(batt::status_from_retval(retval));

  const auto restore = syscall_retry([&] {
    return ::lseek(fd, original, SEEK_SET);
  });

  BATT_REQUIRE_OK(batt::status_from_retval(restore));

  return retval;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<i32> get_fd_flags(int fd)
{
#if BATT_PLATFORM_IS_WINDOWS
  return {batt::StatusCode::kUnimplemented};
#else
  const int retval = batt::syscall_retry([&] {
    return ::fcntl(fd, F_GETFD);
  });
  BATT_REQUIRE_OK(batt::status_from_retval(retval));

  return retval;
#endif
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status set_fd_flags(int fd, i32 flags)
{
#if BATT_PLATFORM_IS_WINDOWS
  return {batt::StatusCode::kUnimplemented};
#else
  const int retval = batt::syscall_retry([&] {
    return ::fcntl(fd, F_SETFD, flags);
  });
  return batt::status_from_retval(retval);
#endif
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status update_fd_flags(int fd, EnableFileFlags enable_flags, DisableFileFlags disable_flags)
{
#if BATT_PLATFORM_IS_WINDOWS
  return {batt::StatusCode::kUnimplemented};
#else
  StatusOr<i32> current_flags = get_fd_flags(fd);
  BATT_REQUIRE_OK(current_flags);

  const i32 desired_flags = (*current_flags | i32{enable_flags}) & ~i32{disable_flags};
  return set_fd_flags(fd, desired_flags);
#endif
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<i32> get_file_status_flags(int fd)
{
#if BATT_PLATFORM_IS_WINDOWS
  return {batt::StatusCode::kUnimplemented};
#else
  const int retval = batt::syscall_retry([&] {
    return ::fcntl(fd, F_GETFL);
  });
  BATT_REQUIRE_OK(batt::status_from_retval(retval));

  return retval;
#endif
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status set_file_status_flags(int fd, i32 flags)
{
#if BATT_PLATFORM_IS_WINDOWS
  return {batt::StatusCode::kUnimplemented};
#else
  const int retval = batt::syscall_retry([&] {
    return ::fcntl(fd, F_SETFL, flags);
  });
  return batt::status_from_retval(retval);
#endif
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status update_file_status_flags(int fd, EnableFileFlags enable_flags,
                                DisableFileFlags disable_flags)
{
#if BATT_PLATFORM_IS_WINDOWS
  return {batt::StatusCode::kUnimplemented};
#else
  StatusOr<i32> current_flags = get_file_status_flags(fd);
  BATT_REQUIRE_OK(current_flags);

  const i32 desired_flags = (*current_flags | i32{enable_flags}) & ~i32{disable_flags};
  return set_file_status_flags(fd, desired_flags);
#endif
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status enable_raw_io_fd(int fd, bool enabled)
{
#ifdef LLFS_PLATFORM_IS_LINUX  //----- --- -- -  -  -   -

  // TODO [tastolfi 2022-06-21] Add O_SYNC/O_DSYNC to the flags masks below once Linux supports
  // this (https://man7.org/linux/man-pages/man2/fcntl.2.html#BUGS)
  //
  if (enabled) {
    return update_file_status_flags(fd, EnableFileFlags{O_DIRECT}, DisableFileFlags{0});
  } else {
    return update_file_status_flags(fd, EnableFileFlags{0}, DisableFileFlags{O_DIRECT});
  }

#else  //----- --- -- -  -  -   -

  (void)fd;
  (void)enabled;

  LLFS_LOG_WARNING() << "enable_raw_io_fd only supported on Linux!";

  return OkStatus();

#endif  //----- --- -- -  -  -   -
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status file_sync_fd(int fd)
{
#if LLFS_PLATFORM_IS_LINUX
  const int retval = fsync(fd);
  return batt::status_from_retval(retval);

#elif BATT_PLATFORM_IS_WINDOWS
  BATT_ASSIGN_OK_RESULT(HANDLE handle, detail::handle_from_fd(fd));
  return detail::status_from_win32_retval(::FlushFileBuffers(handle));

#else
#error Unsupported platform!
#endif
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status file_sync_data_fd(int fd)
{
#if LLFS_PLATFORM_IS_LINUX
  const int retval = fdatasync(fd);
  return batt::status_from_retval(retval);

#elif BATT_PLATFORM_IS_WINDOWS
  return file_sync_fd(fd);

#else
#error Unsupported platform!
#endif
}

}  // namespace llfs
