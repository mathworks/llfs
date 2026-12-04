//#=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++
//
// Part of the LLFS Project, under Apache License v2.0.
// See https://www.apache.org/licenses/LICENSE-2.0 for license information.
// SPDX short identifier: Apache-2.0
//
//+++++++++++-+-+--+----- --- -- -  -  -   -

#include "ioring_file.hpp"
//

namespace llfs {

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
/*static*/ StatusOr<IoRing::File> IoRing::File::open_with_flags(
    const IoRing& io_ring,                   //
    const std::filesystem::path& file_path,  //
    OpenForRead open_for_read,               //
    OpenForWrite open_for_write,             //
    OpenForAppend open_for_append,           //
    OpenRawIO open_raw_io,                   //
    OpenForCreate open_for_create) noexcept
{
  LLFS_VLOG(1) << "entered File::open";
  auto on_scope_exit = batt::finally([&] {
    LLFS_VLOG(1) << "leaving File::open";
  });

  IoRing::File file;

  file.raw_io_ = open_raw_io;

  boost::asio::file_base::flags flags = [&] {
    if (open_for_read && open_for_write) {
      return boost::asio::file_base::read_write;
    }
    if (open_for_write) {
      return boost::asio::file_base::write_only;
    }
    BATT_CHECK(open_for_read);
    return boost::asio::file_base::read_only;
  }();

  if (open_for_append) {
    flags |= boost::asio::file_base::append;
  }
  if (open_raw_io) {
    flags |= boost::asio::file_base::sync_all_on_write;
  }
  if (open_for_create) {
    flags |= boost::asio::file_base::create | boost::asio::file_base::exclusive |
             boost::asio::file_base::truncate;
  }

  try {
    file.file_ = boost::asio::random_access_file{
        io_ring.get_io_context(),
        file_path.string(),
        flags,
    };
  } catch (const boost::system::system_error& e) {
    BATT_FAIL_WITH_CODE(batt::status_from_error_code(e.code()));
  } catch (...) {
    BATT_FAIL_WITH_CODE(batt::StatusCode::kUnknown);
  }

  return file;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
/*static*/ StatusOr<IoRing::File> IoRing::File::from_fd(const IoRing& io_ring, int fd) noexcept
{
  StatusOr<boost::asio::random_access_file::native_handle_type> handle =
#if BATT_PLATFORM_IS_LINUX
      fd;
#elif BATT_PLATFORM_IS_WINDOWS
      detail::handle_from_fd(fd);
#else
#error Define for your platform!
#endif
  BATT_REQUIRE_OK(handle);

  IoRing::File file;

  try {
    file.file_ = boost::asio::random_access_file{io_ring.get_io_context(), *handle};
  } catch (const boost::system::system_error& e) {
    BATT_FAIL_WITH_CODE(batt::status_from_error_code(e.code())) << BATT_INSPECT(e.what());
  } catch (...) {
    BATT_FAIL_WITH_CODE(batt::StatusCode::kUnknown);
  }

  return file;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
template <typename ConstBufferT>
Status IoRing::File::write_all_impl(i64 offset, ConstBufferT buffer)
{
  while (buffer.size() != 0) {
    if (this->raw_io_) {
      BATT_CHECK_EQ(batt::round_down_bits(Self::kBlockAlignmentLog2, offset), offset);
      BATT_CHECK_EQ(batt::round_down_bits(Self::kBlockAlignmentLog2, buffer.size()), buffer.size());
    }
    StatusOr<i32> n_written = batt::Task::await<StatusOr<i32>>([&](auto&& handler) {
      this->async_write_some(offset, buffer, BATT_FORWARD(handler));
    });
    BATT_REQUIRE_OK(n_written);
    offset += *n_written;
    buffer += *n_written;
  }
  return batt::OkStatus();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
template <typename MutableBufferT>
Status IoRing::File::read_all_impl(i64 offset, MutableBufferT buffer)
{
  while (buffer.size() != 0) {
    LLFS_DVLOG(1) << "IoRing::File::read_all about to async_read_some; " << BATT_INSPECT(offset)
                  << BATT_INSPECT((void*)buffer.data()) << BATT_INSPECT(buffer.size());
    StatusOr<i32> n_read = batt::Task::await<StatusOr<i32>>([&](auto&& handler) {
      this->async_read_some(offset, buffer, BATT_FORWARD(handler));
    });
    LLFS_DVLOG(1) << BATT_INSPECT(n_read);
    BATT_REQUIRE_OK(n_read);

    if (*n_read == 0) {
      LLFS_DVLOG(1) << "read_all read 0 Bytes. Returning OutOfRange Error.";
      return batt::StatusCode::kOutOfRange;
    }

    offset += *n_read;
    buffer += *n_read;
  }
  return batt::OkStatus();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status IoRing::File::write_all(i64 offset, ConstBuffer buffer)
{
  return this->write_all_impl(offset, buffer);
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status IoRing::File::write_all(i64 offset, ConstRegisteredBuffer buffer)
{
  return this->write_all_impl(offset, buffer);
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status IoRing::File::read_all(i64 offset, MutableBuffer buffer)
{
  return this->read_all_impl(offset, buffer);
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status IoRing::File::read_all(i64 offset, MutableRegisteredBuffer buffer)
{
  return this->read_all_impl(offset, buffer);
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status IoRing::File::close()
{
  this->file_ = None;

  return OkStatus();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<u64> IoRing::File::get_file_size() noexcept
{
  if (!this->file_) {
    return {batt::StatusCode::kFailedPrecondition};
  }
  boost::system::error_code ec;
  u64 n = this->file_->size(ec);
  BATT_REQUIRE_OK(ec);
  return n;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status IoRing::File::set_file_size(u64 n) noexcept
{
  if (!this->file_) {
    return {batt::StatusCode::kFailedPrecondition};
  }
  boost::system::error_code ec;
  BATT_REQUIRE_OK(this->file_->resize(n, ec));
  return OkStatus();
}

}  // namespace llfs
