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

#include <batteries/type_traits.hpp>
#include <batteries/utility.hpp>

#include <boost/asio/associated_allocator.hpp>

namespace llfs {

namespace detail {

template <typename Handler>
struct PostFnInvoker {
  using allocator_type = typename boost::asio::associated_allocator<Handler>::type;

  //----- --- -- -  -  -   -

  template <typename HandlerArg, typename = batt::EnableIfNoShadow<PostFnInvoker, HandlerArg>>
  explicit PostFnInvoker(HandlerArg&& arg) noexcept : handler_{arg}
  {
  }

  PostFnInvoker(const PostFnInvoker&) = default;
  PostFnInvoker& operator=(const PostFnInvoker&) = default;

  allocator_type get_allocator() const noexcept
  {
    return boost::asio::get_associated_allocator(this->handler_);
  }

  template <typename = std::enable_if_t<batt::IsCallable<Handler&>{}>,
            BATT_UNIQUE_TEMPLATE_OVERLOAD>
  decltype(auto) operator()() noexcept(noexcept(std::declval<Handler&>()()))
  {
    this->handler_();
  }

  template <typename = std::enable_if_t<!batt::IsCallable<Handler&>{} &&
                                        batt::IsCallable<Handler&, StatusOr<i32>>{}>,
            BATT_UNIQUE_TEMPLATE_OVERLOAD>
  decltype(auto) operator()() noexcept(
      noexcept(std::declval<Handler&>()(std::declval<StatusOr<i32>>())))
  {
    this->handler_(StatusOr<i32>{0});
  }

  //----- --- -- -  -  -   -

  Handler handler_;
};

}  //namespace detail

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
template <typename Handler>
void IoRingImpl::post(Handler&& handler) noexcept
{
  BATT_CHECK(this->io_exec_);

  detail::PostFnInvoker<std::decay_t<Handler>> invoker{BATT_FORWARD(handler)};

  auto allocator = boost::asio::get_associated_allocator(invoker);
  this->io_exec_->post(BATT_FORWARD(invoker), BATT_FORWARD(allocator));
}

}  // namespace llfs
