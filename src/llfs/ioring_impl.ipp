//=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++
//
// Part of the LLFS Project, under Apache License v2.0.
// See https://www.apache.org/licenses/LICENSE-2.0 for license information.
// SPDX short identifier: Apache-2.0
//
//+++++++++++-+-+--+----- --- -- -  -  -   -
#pragma once
#define LLFS_IORING_IMPL_IPP

#include "ioring_impl.hpp"
//

namespace llfs {

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
template <typename Handler>
void IoRingImpl::post(Handler&& handler) noexcept
{
  auto allocator = get_associated_allocator(handler);
  this->io_exec_.post(BATT_FORWARD(handler), BATT_FORWARD(allocator));
}

}  // namespace llfs
