//#=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++
//
// Part of the LLFS Project, under Apache License v2.0.
// See https://www.apache.org/licenses/LICENSE-2.0 for license information.
// SPDX short identifier: Apache-2.0
//
//+++++++++++-+-+--+----- --- -- -  -  -   -

#include <llfs/ioring_file_runtime_options.hpp>
//

#include <llfs/filesystem.hpp>

namespace llfs {

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
/*static*/ IoRingFileRuntimeOptions IoRingFileRuntimeOptions::with_default_values(
    const IoRing& io_ring)
{
  return IoRingFileRuntimeOptions{
      .io_ring = io_ring,
      .use_raw_io = true,
      .allow_read = true,
      .allow_write = true,
  };
}

//==#==========+==+=+=++=+++++++++++-+-+--+----- --- -- -  -  -   -
//
StatusOr<IoRing::File> open_ioring_file(const std::string& file_name,
                                        const IoRingFileRuntimeOptions& file_options)
{
  auto open_for_read = OpenForRead{true};
  auto open_for_write = OpenForWrite{true};
  auto open_raw_io = OpenRawIO{false};

  if (file_options.use_raw_io) {
    open_raw_io = OpenRawIO{true};
  }
  if (file_options.allow_read) {
    open_for_read = OpenForRead{true};
  }
  if (file_options.allow_write) {
    open_for_write = OpenForWrite{true};
  }

  BATT_ASSIGN_OK_RESULT(
      int fd, open_file_with_flags(file_name, open_for_read, open_for_write, open_raw_io));

  return IoRing::File::from_fd(file_options.io_ring, fd);
}

}  // namespace llfs
