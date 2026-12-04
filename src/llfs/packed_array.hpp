//#=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++
//
// Part of the LLFS Project, under Apache License v2.0.
// See https://www.apache.org/licenses/LICENSE-2.0 for license information.
// SPDX short identifier: Apache-2.0
//
//+++++++++++-+-+--+----- --- -- -  -  -   -

#pragma once
#ifndef LLFS_PACKED_ARRAY_HPP
#define LLFS_PACKED_ARRAY_HPP

#include <llfs/data_layout.hpp>
#include <llfs/optional.hpp>
#include <llfs/seq.hpp>

#include <batteries/optional.hpp>
#include <batteries/static_assert.hpp>
#include <batteries/suppress.hpp>

#include <cstring>

namespace llfs {

#pragma pack(push, 1)

//=#=#==#==#===============+=+=+=+=++=++++++++++++++-++-+--+-+----+---------------
//
struct PackedArrayBase {
  //+++++++++++-+-+--+----- --- -- -  -  -   -

  little_u24 item_count;
  u8 pad;
  little_u32 size_in_bytes{0};

  //+++++++++++-+-+--+----- --- -- -  -  -   -

  PackedArrayBase(const PackedArrayBase&) = delete;
  PackedArrayBase& operator=(const PackedArrayBase&) = delete;

  //----- --- -- -  -  -   -

  bool empty() const
  {
    return this->item_count == 0;
  }

  usize size() const
  {
    return this->item_count;
  }

  void initialize_size_in_bytes(usize size_in_bytes)
  {
    this->size_in_bytes = size_in_bytes;
  }

  Optional<usize> get_size_in_bytes() const
  {
    return this->size_in_bytes;
  }
};

#pragma pack(pop)

static_assert(sizeof(PackedArrayBase) == 8);

#pragma pack(push, 1)

//=#=#==#==#===============+=+=+=+=++=++++++++++++++-++-+--+-+----+---------------
//
template <typename T>
struct PackedArray : PackedArrayBase {
  //----- --- -- -  -  -   -
  // It is illegal to declare a zero sized array; this struct, after the base struct, contains an
  // array of T, whose length is equal to PackedArrayBase::item_count.
  //
  // T items[0];
  //----- --- -- -  -  -   -

  // This struct must never be copied since that would invalidate `items`.
  //
  PackedArray(const PackedArray&) = delete;
  PackedArray& operator=(const PackedArray&) = delete;

  using value_type = T;
  using iterator = T*;
  using const_iterator = const T*;

  template <typename I>
  void initialize(I count_arg) noexcept
  {
    BATT_SUPPRESS_IF_GCC("-Wstringop-overflow")

    std::memset(this, 0, sizeof(PackedArray));

    BATT_UNSUPPRESS_IF_GCC()

    this->item_count = count_arg;

    BATT_CHECK_EQ(count_arg, this->item_count.value());
  }

  T* mut_items() noexcept
  {
    return reinterpret_cast<T*>(this + 1);
  }

  const T* items() const noexcept
  {
    return reinterpret_cast<const T*>(this + 1);
  }

  T& operator[](usize index) noexcept
  {
    return *(this->mut_items() + index);
  }

  const T& operator[](usize index) const noexcept
  {
    return *(this->items() + index);
  }

  iterator begin() noexcept
  {
    return this->mut_items();
  }

  iterator end() noexcept
  {
    return this->mut_items() + this->item_count.value();
  }

  const_iterator begin() const noexcept
  {
    return this->items();
  }

  const_iterator end() const noexcept
  {
    return this->items() + this->item_count.value();
  }

  const T& front() const noexcept
  {
    return *this->items();
  }

  const T& back() const noexcept
  {
    return this->operator[](this->item_count - 1);
  }

  T* data() noexcept
  {
    return this->mut_items();
  }

  const T* data() const noexcept
  {
    return this->items();
  }

  auto debug_dump(const void* base) const
  {
    return [base, this](std::ostream& out) {
      out << "[" << byte_distance(base, this) << ".." << byte_distance(base, this + 1)
          << "] PackedArray<" << typeid(T).name() << "> {" << std::endl
          << " .size=" << this->item_count.value() << ";" << std::endl;

      for (const auto& item : *this) {
        out << " .item=" << item.debug_dump(base) << ";" << std::endl;
      }

      out << "} PackedArray;" << std::endl;
    };
  }
};

#pragma pack(pop)

template <typename T>
inline auto as_seq(const PackedArray<T>& packed)
{
  return as_seq(packed.data(), packed.data() + packed.size());
}

BATT_STATIC_ASSERT_EQ(sizeof(PackedArray<char>), 8);
BATT_STATIC_ASSERT_EQ(sizeof(PackedArray<u64>), 8);

template <typename T>
inline usize packed_array_size(usize item_count, batt::StaticType<T> = {})
{
  return sizeof(PackedArray<T>) + sizeof(T) * item_count;
}

template <typename T>
inline usize packed_sizeof(const PackedArray<T>& a)
{
  return packed_array_size<T>(a.item_count);
}

template <typename T>
batt::Status validate_packed_value(const PackedArray<T>& a, const void* buffer_data,
                                   usize buffer_size)
{
  BATT_REQUIRE_OK(validate_packed_struct(a, buffer_data, buffer_size));
  BATT_REQUIRE_OK(validate_packed_byte_range(&a, packed_array_size(a.size(), batt::StaticType<T>{}),
                                             buffer_data, buffer_size));

  for (const auto& item : a) {
    BATT_REQUIRE_OK(validate_packed_value(item, buffer_data, buffer_size));
  }

  return batt::OkStatus();
}

template <boost::endian::order kOrder, typename T, usize kNBits>
batt::Status validate_packed_value(
    const PackedArray<boost::endian::endian_arithmetic<kOrder, T, kNBits>>& a,
    const void* buffer_data, usize buffer_size)
{
  BATT_REQUIRE_OK(validate_packed_struct(a, buffer_data, buffer_size));
  BATT_REQUIRE_OK(validate_packed_byte_range(&a, packed_array_size(a.size(), batt::StaticType<T>{}),
                                             buffer_data, buffer_size));

  return batt::OkStatus();
}

}  // namespace llfs

#endif  // LLFS_PACKED_ARRAY_HPP

#include <llfs/packed_seq.hpp>
