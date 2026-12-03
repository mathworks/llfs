//#=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++
//
// Part of the LLFS Project, under Apache License v2.0.
// See https://www.apache.org/licenses/LICENSE-2.0 for license information.
// SPDX short identifier: Apache-2.0
//
//+++++++++++-+-+--+----- --- -- -  -  -   -

#pragma once
#ifndef LLFS_IORING_FILE_HPP
#define LLFS_IORING_FILE_HPP

#include <llfs/config.hpp>
//

#include <llfs/filesystem.hpp>
#include <llfs/ioring.hpp>

#include <boost/asio/random_access_file.hpp>

namespace llfs {

//=#=#==#==#===============+=+=+=+=++=++++++++++++++-++-+--+-+----+---------------
//
class IoRing::File
{
 public:
  using Self = File;

  static StatusOr<File> open_with_flags(const IoRing& io_ring,
                                        const std::filesystem::path& file_path,
                                        OpenForRead open_for_read, OpenForWrite open_for_write,
                                        OpenForAppend open_for_append, OpenRawIO open_raw_io,
                                        OpenForCreate open_for_create) noexcept;

  template <typename... FlagArgs>
  static StatusOr<File> open(const IoRing& io_ring, const std::filesystem::path& file_path,
                             FlagArgs&&... flag_args) noexcept
  {
    return Self::open_with_flags(
        io_ring, file_path,  //
        batt::get_typed_arg(OpenForRead{true}, BATT_FORWARD(flag_args)...),
        batt::get_typed_arg(OpenForWrite{true}, BATT_FORWARD(flag_args)...),
        batt::get_typed_arg(OpenForAppend{false}, BATT_FORWARD(flag_args)...),
        batt::get_typed_arg(OpenRawIO{false}, BATT_FORWARD(flag_args)...),
        batt::get_typed_arg(OpenForCreate{false}, BATT_FORWARD(flag_args)...));
  }

  static StatusOr<File> from_fd(const IoRing& io_ring, int fd) noexcept;

  //+++++++++++-+-+--+----- --- -- -  -  -   -

  // All offsets and buffers sizes must be aligned to 2^(this value).
  //
  static constexpr i32 kBlockAlignmentLog2 = 12;

  File() = default;

  File(const File&) = delete;
  File& operator=(const File&) = delete;

  File(File&&) noexcept = default;
  File& operator=(File&&) noexcept = default;

  ~File() = default;

  // Asynchronously reads data from the file starting at the given offset, copying read data into
  // the memory pointed to by `buffers`. Invokes `handler` from within `IoRing::run()` with error
  // status or the number of bytes successfully read.
  //
  template <typename MutableBufferSequence, typename Handler = void(StatusOr<i32>)>
  void async_read_some(i64 offset, MutableBufferSequence&& buffers, Handler&& handler);

  // Asynchronously writes the contents of `buffers` to the file starting at the given offset.
  // Invokes `handler` from within `IoRing::run()` with error status or the number of bytes
  // successfully written.
  //
  template <typename ConstBufferSequence, typename Handler = void(StatusOr<i32>)>
  void async_write_some(i64 offset, ConstBufferSequence&& buffers, Handler&& handler);

  // Writes the entire contents of `buffer` to the file at the given byte `offset`.  Blocking
  // call (using batt::Task::await).
  //
  Status write_all(i64 offset, ConstBuffer buffer);

  // Fills `buffer` with data read from the file at the given byte `offset`.  Blocking call
  // (using batt::Task::await).
  //
  Status read_all(i64 offset, MutableBuffer buffer);

  // Closes the file.  Releases ownership of the file descriptor (fd) and cancels any ongoing I/O.
  //
  Status close();

  /** \brief Returns the size of the file in bytes.
   */
  StatusOr<u64> get_file_size() noexcept;

  /** \brief Sets the size of the file in bytes, truncating data or extending with zeros as needed.
   */
  Status set_file_size(u64 n) noexcept;

 private:
  Optional<boost::asio::random_access_file> file_;
  OpenRawIO raw_io_{false};
};

namespace detail {

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
template <typename WrappedHandlerFn>
  requires std::invocable<WrappedHandlerFn, StatusOr<i32>>
struct IoRingFileHandler {
  using allocator_type = boost::asio::associated_allocator_t<WrappedHandlerFn>;

  //----- --- -- -  -  -   -

  template <typename H, typename = batt::EnableIfNoShadow<IoRingFileHandler, H>>
  explicit IoRingFileHandler(H&& handler) noexcept : handler_{BATT_FORWARD(handler)}
  {
  }

  allocator_type get_allocator() const noexcept
  {
    return boost::asio::get_associated_allocator(this->handler_);
  }

  void operator()(const boost::system::error_code& ec, usize bytes_transferred) noexcept(
      noexcept(std::declval<WrappedHandlerFn>()(std::declval<StatusOr<i32>>())))
  {
    if (ec) {
      this->handler_(StatusOr<i32>{batt::status_from_error_code(ec)});
    } else {
      this->handler_(StatusOr<i32>{BATT_CHECKED_CAST(i32, bytes_transferred)});
    }
  }

  //----- --- -- -  -  -   -

  WrappedHandlerFn handler_;
};

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
template <typename H>
inline IoRingFileHandler<std::decay_t<H>> wrap_ioring_file_handler(H&& handler) noexcept
{
  return IoRingFileHandler<std::decay_t<H>>{BATT_FORWARD(handler)};
}

}  // namespace detail

//#=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
template <typename MutableBufferSequence, typename Handler>
inline void IoRing::File::async_read_some(i64 offset, MutableBufferSequence&& buffers,
                                          Handler&& handler)
{
#if 1
  BATT_CHECK(this->file_);

  this->file_->async_read_some_at(BATT_CHECKED_CAST(u64, offset), BATT_FORWARD(buffers),
                                  detail::wrap_ioring_file_handler(BATT_FORWARD(handler)));

#else
  LLFS_DVLOG(1) << "async_read_some(mulitple buffers)";
  this->io_ring_impl_->submit(
      BATT_FORWARD(buffers), BATT_FORWARD(handler),
      [offset, this](struct io_uring_sqe* sqe, auto& op) {
        if (this->registered_fd_ == -1) {
          io_uring_prep_readv(sqe, this->fd_, op.iov_, op.iov_count_, offset);
        } else {
          io_uring_prep_readv(sqe, this->registered_fd_, op.iov_, op.iov_count_, offset);
          sqe->flags |= IOSQE_FIXED_FILE;
        }
      });
#endif
}

#if 0

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
template <typename Handler>
inline void IoRing::File::async_read_some(i64 offset, const MutableBuffer& buffer,
                                          Handler&& handler)
{
  static const std::vector<MutableBuffer> empty;

  LLFS_DVLOG(1) << "async_read_some(single buffer)";
  this->io_ring_impl_->submit(
      empty, BATT_FORWARD(handler),
      [&buffer, offset, this](struct io_uring_sqe* sqe, auto& /*op*/) {
        if (this->registered_fd_ == -1) {
          io_uring_prep_read(sqe, this->fd_, buffer.data(), buffer.size(), offset);
          LLFS_DVLOG(1) << "async_read_some - NOT registered fd " << BATT_INSPECT(int(sqe->flags));
        } else {
          LLFS_DVLOG(1) << "async_read_some - registered fd";
          io_uring_prep_read(sqe, this->registered_fd_, buffer.data(), buffer.size(), offset);
          sqe->flags |= IOSQE_FIXED_FILE;
        }
      });
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
template <typename Handler>
inline void IoRing::File::async_read_some_fixed(i64 offset, const MutableBuffer& buffer,
                                                int buf_index, Handler&& handler)
{
  static const std::vector<MutableBuffer> empty;

  LLFS_DVLOG(1) << "async_read_some(single buffer)";
  this->io_ring_impl_->submit(
      empty, BATT_FORWARD(handler),
      [&buffer, offset, buf_index, this](struct io_uring_sqe* sqe, auto& /*op*/) {
        if (this->registered_fd_ == -1) {
          io_uring_prep_read_fixed(sqe, this->fd_, buffer.data(), buffer.size(), offset, buf_index);
          LLFS_DVLOG(1) << "async_read_some - NOT registered fd " << BATT_INSPECT(int(sqe->flags));
        } else {
          LLFS_DVLOG(1) << "async_read_some - registered fd";
          io_uring_prep_read_fixed(sqe, this->registered_fd_, buffer.data(), buffer.size(), offset,
                                   buf_index);
          sqe->flags |= IOSQE_FIXED_FILE;
        }
      });
}

#endif

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
template <typename ConstBufferSequence, typename Handler>
inline void IoRing::File::async_write_some(i64 offset, ConstBufferSequence&& buffers,
                                           Handler&& handler)
{
#if 1
  BATT_CHECK(this->file_);

  this->file_->async_write_some_at(BATT_CHECKED_CAST(u64, offset), BATT_FORWARD(buffers),
                                   detail::wrap_ioring_file_handler(BATT_FORWARD(handler)));

#else
  this->io_ring_impl_->submit(
      BATT_FORWARD(buffers), BATT_FORWARD(handler),
      [offset, this](struct io_uring_sqe* sqe, auto& op) {
        if (this->registered_fd_ == -1) {
          io_uring_prep_writev(sqe, this->fd_, op.iov_, op.iov_count_, offset);
        } else {
          io_uring_prep_writev(sqe, this->registered_fd_, op.iov_, op.iov_count_, offset);
          sqe->flags |= IOSQE_FIXED_FILE;
        }
      });
#endif
}

#if 0

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
template <typename Handler>
inline void IoRing::File::async_write_some(i64 offset, const ConstBuffer& buffer, Handler&& handler)
{
  static const std::vector<ConstBuffer> empty;

  this->io_ring_impl_->submit(
      empty, BATT_FORWARD(handler),
      [&buffer, offset, this](struct io_uring_sqe* sqe, auto& /*op*/) {
        if (this->registered_fd_ == -1) {
          io_uring_prep_write(sqe, this->fd_, buffer.data(), buffer.size(), offset);
        } else {
          io_uring_prep_write(sqe, this->registered_fd_, buffer.data(), buffer.size(), offset);
          sqe->flags |= IOSQE_FIXED_FILE;
        }
      });
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
template <typename Handler>
inline void IoRing::File::async_write_some_fixed(i64 offset, const ConstBuffer& buffer,
                                                 int buf_index, Handler&& handler)
{
  static const std::vector<ConstBuffer> empty;

  this->io_ring_impl_->submit(
      empty, BATT_FORWARD(handler),
      [&buffer, buf_index, offset, this](struct io_uring_sqe* sqe, auto& /*op*/) {
        if (this->registered_fd_ == -1) {
          io_uring_prep_write_fixed(sqe, this->fd_, buffer.data(), buffer.size(), offset,
                                    buf_index);
        } else {
          io_uring_prep_write_fixed(sqe, this->registered_fd_, buffer.data(), buffer.size(), offset,
                                    buf_index);
          sqe->flags |= IOSQE_FIXED_FILE;
        }
      });
}

#endif

}  // namespace llfs

#endif  // LLFS_IORING_FILE_HPP
