//#=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++
//
// Part of the LLFS Project, under Apache License v2.0.
// See https://www.apache.org/licenses/LICENSE-2.0 for license information.
// SPDX short identifier: Apache-2.0
//
//+++++++++++-+-+--+----- --- -- -  -  -   -

#pragma once
#define LLFS_IORING_IMPL_HPP

#include <llfs/config.hpp>
//

#include <llfs/api_types.hpp>
#include <llfs/buffer.hpp>
#include <llfs/int_types.hpp>
#include <llfs/optional.hpp>
#include <llfs/slice.hpp>
#include <llfs/status.hpp>

#include <boost/beast/core/buffers_range.hpp>

#include <batteries/asio/io_context.hpp>
#include <batteries/assert.hpp>
#include <batteries/async/handler.hpp>
#include <batteries/static_assert.hpp>

#include <boost/asio/buffer_registration.hpp>

#include <condition_variable>
#include <iterator>
#include <memory>
#include <mutex>
#include <vector>

namespace llfs {

using ConstRegisteredBuffer = boost::asio::const_registered_buffer;
using RegisteredConstBuffer = boost::asio::const_registered_buffer;
using MutableRegisteredBuffer = boost::asio::mutable_registered_buffer;
using RegisteredMutableBuffer = boost::asio::mutable_registered_buffer;

class IoRingImpl
{
 public:
  static StatusOr<std::unique_ptr<IoRingImpl>> make_new(MaxQueueDepth entries) noexcept;

  using BufferRegistration = boost::asio::buffer_registration<Slice<MutableBuffer>>;

  //+++++++++++-+-+--+----- --- -- -  -  -   -

  // IoRingImpl is noncopyable.
  //
  IoRingImpl(const IoRingImpl&) = delete;
  IoRingImpl& operator=(const IoRingImpl&) = delete;

  // Closes down the io_uring context and frees all resources.
  //
  ~IoRingImpl() noexcept;

  //+++++++++++-+-+--+----- --- -- -  -  -   -

  boost::asio::io_context& get_io_context() noexcept
  {
    BATT_CHECK(this->io_);
    return *this->io_;
  }

  bool is_valid() const noexcept;

  void on_work_started() noexcept;

  void on_work_finished() noexcept;

  Status run() noexcept;

  void stop() noexcept;

  void reset() noexcept;

  template <typename Handler>
  void post(Handler&& handler) noexcept;

  /** \brief Register buffers for faster I/O.  Automatically un-registers the previous set of
   * buffers.
   */
  StatusOr<Slice<const MutableRegisteredBuffer>> register_buffers(
      const Slice<MutableBuffer>& buffers) noexcept;

  StatusOr<Slice<const MutableRegisteredBuffer>> get_registered_buffers() noexcept;

  Status unregister_buffers() noexcept;

  //+++++++++++-+-+--+----- --- -- -  -  -   -
 private:
  //+++++++++++-+-+--+----- --- -- -  -  -   -

  // Use static make_new to create instances of this class.
  //
  IoRingImpl() = default;

  //+++++++++++-+-+--+----- --- -- -  -  -   -

  Optional<boost::asio::io_context> io_;
  Optional<boost::asio::io_context::executor_type> io_exec_;

  std::mutex buffer_registration_mutex_;
  std::vector<MutableBuffer> raw_buffers_;
  std::vector<MutableRegisteredBuffer> registered_buffers_;
  Optional<boost::asio::buffer_registration<Slice<MutableBuffer>>> buffer_registration_;
};

//=#=#==#==#===============+=+=+=+=++=++++++++++++++-++-+--+-+----+---------------

}  //namespace llfs

#include "ioring_impl.ipp"
