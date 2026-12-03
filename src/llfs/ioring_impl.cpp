//=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++
//
// Part of the LLFS Project, under Apache License v2.0.
// See https://www.apache.org/licenses/LICENSE-2.0 for license information.
// SPDX short identifier: Apache-2.0
//
//+++++++++++-+-+--+----- --- -- -  -  -   -

#include "ioring_impl.hpp"
//

namespace llfs {

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
/*static*/ StatusOr<std::unique_ptr<IoRingImpl>> IoRingImpl::make_new(MaxQueueDepth entries
                                                                      [[maybe_unused]]) noexcept
{
  std::unique_ptr<IoRingImpl> impl{new IoRingImpl{}};

#if BATT_PLATFORM_IS_LINUX && defined(BOOST_ASIO_HAS_IO_URING)
  impl->io_.emplace(
      boost::asio::config_from_string(batt::to_string("reactor.io_uring_ring_size=", entries)));
#else
  impl->io_.emplace();
#endif

  impl->io_exec_ = impl->io_->get_executor();

  return impl;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
IoRingImpl::~IoRingImpl() noexcept
{
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
bool IoRingImpl::is_valid() const noexcept
{
  return bool{this->io_};
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
void IoRingImpl::on_work_started() noexcept
{
  BATT_CHECK(this->io_);
  BATT_CHECK(this->io_exec_);

  LLFS_VLOG(1) << "on_work_started";

  this->io_exec_->on_work_started();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
void IoRingImpl::on_work_finished() noexcept
{
  BATT_CHECK(this->io_);
  BATT_CHECK(this->io_exec_);

  LLFS_VLOG(1) << "on_work_finished";

  this->io_exec_->on_work_finished();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status IoRingImpl::run() noexcept
{
  BATT_CHECK(this->io_);
  BATT_CHECK(this->io_exec_);

  this->io_->run();

  return OkStatus();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
void IoRingImpl::stop() noexcept
{
  BATT_CHECK(this->io_);
  BATT_CHECK(this->io_exec_);

  this->io_->stop();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
void IoRingImpl::reset() noexcept
{
  BATT_CHECK(this->io_);
  BATT_CHECK(this->io_exec_);

  this->io_->restart();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<Slice<const MutableRegisteredBuffer>> IoRingImpl::register_buffers(
    const Slice<MutableBuffer>& buffers) noexcept
{
  if (!this->io_ || !this->io_exec_) {
    return {batt::StatusCode::kFailedPrecondition};
  }

  try {
    std::scoped_lock<std::mutex> lock{this->buffer_registration_mutex_};
    this->buffer_registration_ = None;
    this->registered_buffers_.clear();
    this->raw_buffers_.clear();

    this->raw_buffers_.assign(buffers.begin(), buffers.end());
    this->buffer_registration_ = boost::asio::buffer_registration<Slice<MutableBuffer>>{
        *this->io_exec_, as_slice(this->raw_buffers_)};

    this->registered_buffers_.assign(this->buffer_registration_->begin(),
                                     this->buffer_registration_->end());

    return as_slice(this->registered_buffers_);

  } catch (const boost::system::system_error& e) {
    return {batt::status_from_error_code(e.code())};
  } catch (...) {
    return {batt::StatusCode::kUnknown};
  }
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<Slice<const MutableRegisteredBuffer>> IoRingImpl::get_registered_buffers() noexcept
{
  if (!this->io_ || !this->io_exec_) {
    return {batt::StatusCode::kFailedPrecondition};
  }

  std::scoped_lock<std::mutex> lock{this->buffer_registration_mutex_};

  if (!this->buffer_registration_) {
    return {batt::StatusCode::kFailedPrecondition};
  }

  BATT_CHECK_EQ(this->raw_buffers_.size(), this->registered_buffers_.size());

  return as_slice(this->registered_buffers_);
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
Status IoRingImpl::unregister_buffers() noexcept
{
  std::scoped_lock<std::mutex> lock{this->buffer_registration_mutex_};

  this->buffer_registration_ = None;
  this->registered_buffers_.clear();
  this->raw_buffers_.clear();

  return OkStatus();
}

}  // namespace llfs
