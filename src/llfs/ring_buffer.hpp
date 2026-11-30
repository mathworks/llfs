//#=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++
//
// Part of the LLFS Project, under Apache License v2.0.
// See https://www.apache.org/licenses/LICENSE-2.0 for license information.
// SPDX short identifier: Apache-2.0
//
//+++++++++++-+-+--+----- --- -- -  -  -   -

#pragma once
#ifndef LLFS_RING_BUFFER_HPP
#define LLFS_RING_BUFFER_HPP

#include <llfs/config.hpp>
//
#include <llfs/api_types.hpp>
#include <llfs/buffer.hpp>
#include <llfs/int_types.hpp>
#include <llfs/status.hpp>
#include <llfs/system_config.hpp>

#include <llfs/logging.hpp>

#include <batteries/assert.hpp>
#include <batteries/bit_ops/bit_count.hpp>
#include <batteries/case_of.hpp>
#include <batteries/double_mapped_buffer.hpp>
#include <batteries/interval.hpp>
#include <batteries/math.hpp>
#include <batteries/small_vec.hpp>

#include <boost/intrusive/options.hpp>
#include <boost/intrusive/slist.hpp>

#include <stdio.h>

#include <cstddef>
#include <mutex>
#include <string>
#include <unordered_map>
#include <variant>

namespace llfs {

// Ring buffer implementation that uses memory mapping to mirror the physical buffer pages twice
// consecutively, so that wrapping at the end of the buffer is dealt with transparently my the MMU.
//
class RingBuffer
{
 public:
  //+++++++++++-+-+--+----- --- -- -  -  -   -

  static constexpr usize kNumSubpools = 1024;

  /** \brief Accesses the global atomic bool flag that controls whether buffer pooling is enabled.
   */
  static std::atomic<bool>& pool_enabled();

  /** \brief Clears the cached buffer pool.
   */
  static void reset_pool();

  static constexpr u16 pool_index_from_buffer_size(BufferSize size);

  static constexpr BufferSize buffer_size_from_pool_index(u16 index);

  //+++++++++++-+-+--+----- --- -- -  -  -   -

  // Create a new RingBuffer with the given size.
  //
  explicit RingBuffer(BufferSize byte_size) noexcept;

  RingBuffer(const RingBuffer&) = delete;
  RingBuffer& operator=(const RingBuffer&) = delete;

  // Destroy the ring buffer.  Will close the file descriptor and unmap all mapped regions that were
  // backed by it.
  //
  ~RingBuffer() noexcept;

  // The total size in bytes of this buffer.
  //
  usize size() const;

  // Return the contents of the buffer (mutable, read/write), shifted by the given offset.  The size
  // of the returned buffer will be equal to `this->size()`.
  //
  MutableBuffer get_mut(usize offset);

  // Return the contents of the buffer (const, read-only), shifted by the given offset.  The size of
  // the returned buffer will be equal to `this->size()`.
  //
  ConstBuffer get(usize offset) const;

  /*! \brief Returns the list of physical buffer offsets for a given logical offset interval,
   * splitting the interval if necessary to account for wrap-around.
   */
  batt::SmallVec<batt::Interval<isize>, 2> physical_offsets_from_logical(
      const batt::Interval<isize>& logical_offsets);

  //+++++++++++-+-+--+----- --- -- -  -  -   -
 private:
  struct Impl;

  /** \brief A linked list of ImplNodes; used to save/reuse resources in the pool.
   */
  using ImplNodeList = boost::intrusive::slist<Impl,                                //
                                               boost::intrusive::cache_last<true>,  //
                                               boost::intrusive::constant_time_size<true>>;
  //----- --- -- -  -  -   -
  /** \brief Holds the resources for a single memory-mapped ring buffer.
   *
   * Instances of this class may be pooled for reuse.
   */
  struct Impl
      : boost::intrusive::slist_base_hook<boost::intrusive::cache_last<true>,
                                          boost::intrusive::constant_time_size<true>> {
    /** \brief The process-unique identifier for this buffer.
     */
    const i64 id_;

    /** \brief The buffer impl.
     */
    batt::DoubleMappedBuffer buffer_;

    /** \brief Whether to save `this` to the global pool when the RingBuffer using it is done.
     */
    bool cache_on_deallocate_;

    //+++++++++++-+-+--+----- --- -- -  -  -   -

    //----- --- -- -  -  -   -
    /** \brief Impl is a move-only type.
     */
    Impl(const Impl&) = delete;

    /** \brief Impl is a move-only type.
     */
    Impl& operator=(const Impl&) = delete;
    //----- --- -- -  -  -   -

    /** \brief Constructs a new Impl.
     */
    Impl(i64 id) noexcept;

    /** \brief Destroys the Impl; if still valid, this also unmaps the memory regions and possibly
     * closes the file descriptor as well.
     */
    ~Impl() = default;
  };

  //----- --- -- -  -  -   -
  /** \brief A thread-safe pool of cached RingBuffer::Impl objects, indexed by size.
   */
  class ImplPool
  {
   public:
    /** \brief Constructs an empty pool.
     */
    ImplPool() = default;

    //----- --- -- -  -  -   -
    /** \brief ImplPool is non-copyable.
     */
    ImplPool(const ImplPool&) = delete;

    /** \brief ImplPool is non-copyable.
     */
    ImplPool& operator=(const ImplPool&) = delete;
    //----- --- -- -  -  -   -

    /** \brief Returns a freshly initialized Impl, if possible reusing resources from the pool.
     */
    auto allocate(BufferSize byte_size) noexcept -> StatusOr<Impl*>;

    /** \brief Inserts `impl` into the pool for future reuse.
     */
    auto deallocate(Impl* impl) noexcept -> void;

    /** \brief Clears all cached buffers from the pool.
     */
    void reset() noexcept;

   private:
    std::mutex mutex_;
    std::array<ImplNodeList, kNumSubpools> pool_;
  };

  //+++++++++++-+-+--+----- --- -- -  -  -   -

  /** \brief Returns a reference to the global, thread-safe buffer pool.
   */
  static auto impl_pool() noexcept -> ImplPool&;

  //+++++++++++-+-+--+----- --- -- -  -  -   -

  /** \brief The buffer/file resources in use by this RingBuffer.
   */
  Impl* impl_;
};

//=#=#==#==#===============+=+=+=+=++=++++++++++++++-++-+--+-+----+---------------

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
inline /*static*/ constexpr u16 RingBuffer::pool_index_from_buffer_size(BufferSize size)
{
  const i32 lz = batt::leading_zero_bits(size);
  const u64 all_bits = size << (lz - 1);
  constexpr u64 mask = ((u64{1} << 59) - 1);
  const u64 all_bits2 = (all_bits + mask) & ~mask;
  const i32 lz2 = batt::leading_zero_bits(all_bits2);
  const u64 all_bits3 = all_bits2 << lz2;

  const u16 bits = (all_bits3 >> 60) & 0xf;
  const u16 shift = (lz - 1 + lz2) & 0x3f;

  const u16 index = (shift << 4) | bits;

  return index;
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
inline /*static*/ constexpr BufferSize RingBuffer::buffer_size_from_pool_index(u16 index)
{
  const i32 shift = (index >> 4) & 0x3f;
  const u64 bits = u64(index & 0xf);

  return BufferSize{(bits << 60) >> shift};
}

}  // namespace llfs

#endif  // LLFS_RING_BUFFER_HPP
