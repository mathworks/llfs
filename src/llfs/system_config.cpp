//#=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++
//
// Part of the LLFS Project, under Apache License v2.0.
// See https://www.apache.org/licenses/LICENSE-2.0 for license information.
// SPDX short identifier: Apache-2.0
//
//+++++++++++-+-+--+----- --- -- -  -  -   -

#include <llfs/system_config.hpp>
//

#include <boost/interprocess/mapped_region.hpp>

namespace llfs {

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
usize system_page_size()
{
  return boost::interprocess::mapped_region::get_page_size();
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
usize round_down_to_page_size_multiple(usize count)
{
  return count - (count % system_page_size());
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
usize round_up_to_page_size_multiple(usize count)
{
  return round_down_to_page_size_multiple(count + system_page_size() - 1);
}

}  // namespace llfs
