//#=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++
//
// Part of the LLFS Project, under Apache License v2.0.
// See https://www.apache.org/licenses/LICENSE-2.0 for license information.
// SPDX short identifier: Apache-2.0
//
//+++++++++++-+-+--+----- --- -- -  -  -   -

#include <llfs/ring_buffer.hpp>
//

#include <llfs/filesystem.hpp>
#include <llfs/status.hpp>
#include <llfs/track_fds.hpp>

#include <batteries/checked_cast.hpp>
#include <batteries/env.hpp>
#include <batteries/syscall_retry.hpp>

namespace llfs {

static_assert(sizeof(char) == 1);

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
/*static*/ void RingBuffer::reset_pool()
{
  RingBuffer::impl_pool().reset();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
/*static*/ auto RingBuffer::impl_pool() noexcept -> ImplPool&
{
  static ImplPool* instance_ = new ImplPool;
  return *instance_;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
/*static*/ std::atomic<bool>& RingBuffer::pool_enabled()
{
  static std::atomic<bool> enabled{
      batt::getenv_as<int>("LLFS_RING_BUFFER_POOL_ENABLED").value_or(1) == 1};

  return enabled;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
auto RingBuffer::ImplPool::allocate(BufferSize byte_size) noexcept -> StatusOr<Impl*>
{
  BufferSize page_aligned_size{round_up_to_page_size_multiple(byte_size)};
  const u16 index = RingBuffer::pool_index_from_buffer_size(page_aligned_size);

  // ---- begin pool lock
  if (RingBuffer::pool_enabled()) {
    std::unique_lock<std::mutex> lock{this->mutex_};

    BATT_CHECK_LT(index, this->pool_.size());
    ImplNodeList& subpool = this->pool_[index];
    if (!subpool.empty()) {
      BATT_CHECK_NE(subpool.size(), 0u);

      std::unique_ptr<Impl> impl{std::addressof(subpool.front())};
      BATT_CHECK_NOT_NULLPTR(impl) << BATT_INSPECT(subpool.size()) << BATT_INSPECT(subpool.empty());

      subpool.pop_front();
      BATT_CHECK(impl->buffer_.is_valid());
      BATT_REQUIRE_OK(impl->buffer_.resize(page_aligned_size));

      return {impl.release()};
    }
    // else - there is no buffer of the required size in the pool; fall-through...
  }
  // ---- end pool lock

  static std::atomic<i64> counter{0};

  auto impl = std::make_unique<Impl>(counter.fetch_add(1));
  BATT_ASSIGN_OK_RESULT(impl->buffer_, batt::DoubleMappedBuffer::allocate(page_aligned_size));
  impl->cache_on_deallocate_ = RingBuffer::pool_enabled();

  return {impl.release()};
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
auto RingBuffer::ImplPool::deallocate(Impl* impl) noexcept -> void
{
  BATT_CHECK_NOT_NULLPTR(impl);
  BATT_CHECK(impl->buffer_.is_valid());
  BATT_CHECK(impl->cache_on_deallocate_);

  const u16 index = RingBuffer::pool_index_from_buffer_size(BufferSize{impl->buffer_.capacity()});
  {
    std::unique_lock<std::mutex> lock{this->mutex_};
    BATT_CHECK_LT(index, this->pool_.size());
    this->pool_[index].push_front(*impl);
  }
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
void RingBuffer::ImplPool::reset() noexcept
{
  std::unique_lock<std::mutex> lock{this->mutex_};
  for (auto& subpool : this->pool_) {
    while (!subpool.empty()) {
      std::unique_ptr<Impl> impl{std::addressof(subpool.front())};
      subpool.pop_front();
    }
  }
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
/*explicit*/ RingBuffer::Impl::Impl(i64 id) noexcept
    : id_{id}
    , buffer_{}
    , cache_on_deallocate_{false}
{
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
/*explicit*/ RingBuffer::RingBuffer(BufferSize byte_size) noexcept
    : impl_{BATT_OK_RESULT_OR_PANIC(RingBuffer::impl_pool().allocate(byte_size))}
{
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
RingBuffer::~RingBuffer() noexcept
{
  if (this->impl_->cache_on_deallocate_ && RingBuffer::pool_enabled()) {
    RingBuffer::impl_pool().deallocate(std::exchange(this->impl_, nullptr));
  }
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
usize RingBuffer::size() const
{
  return this->impl_->buffer_.size();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
MutableBuffer RingBuffer::get_mut(usize offset)
{
  BATT_CHECK_NE(this->size(), 0);
  return this->impl_->buffer_.get_mut(offset % this->size());
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
ConstBuffer RingBuffer::get(usize offset) const
{
  BATT_CHECK_NE(this->size(), 0);
  return this->impl_->buffer_.get(offset % this->size());
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
batt::SmallVec<batt::Interval<isize>, 2> RingBuffer::physical_offsets_from_logical(
    const batt::Interval<isize>& logical_offsets)
{
  const isize physical_begin = logical_offsets.lower_bound % this->size();
  const isize physical_end_no_wrap = physical_begin + logical_offsets.size();
  const isize physical_size = static_cast<isize>(this->size());

  if (physical_end_no_wrap <= physical_size) {
    return {batt::Interval<isize>{physical_begin, physical_end_no_wrap}};
  }
  return {batt::Interval<isize>{physical_begin, physical_size},
          batt::Interval<isize>{0, physical_end_no_wrap - physical_size}};
}

}  // namespace llfs
