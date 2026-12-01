#pragma once

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/virtual_file_system.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

// TODO: Something is incorrect about the type in make_uniq_array<...,
// std::default_delete<DATA_TYPE>, ...>
template <class DATA_TYPE>
inline unique_ptr<DATA_TYPE[], std::default_delete<DATA_TYPE[]>, true>
make_uniq_array2(size_t n) // NOLINT: mimic std style
{
  return unique_ptr<DATA_TYPE[], std::default_delete<DATA_TYPE[]>, true>(
      new DATA_TYPE[n]());
}

inline idx_t ChunkSize(const DataChunk &chunk) {
  return FlatVector::GetCapacity(chunk.data[0]);
}

// Readers of these formats seek all over the file (footer first, then row
// groups / pages in any order). A compressed archive member cannot be seeked
// without re-inflating from the start, so such members keep the buffered
// (whole member in memory) path; everything else streams in O(block) memory.
inline bool NeedsRandomAccess(ClientContext &context,
                              const string &member_path) {
  Value random_access_forced_val;
  auto random_access_forced = context.TryGetCurrentSetting(
      "zipfs_random_access_forced", random_access_forced_val);
  if (!random_access_forced_val.IsNull()) {
    return random_access_forced_val.GetValue<bool>();
  }
  Value random_access_exts_val;
  auto random_access_exts = context.TryGetCurrentSetting(
      "zipfs_random_access_exts", random_access_exts_val);
  if (random_access_exts_val.IsNull()) {
    return false;
  }
  auto random_access_exts_list = ListValue::GetChildren(random_access_exts_val);
  for (auto ext : random_access_exts_list) {
    if (StringUtil::CIEndsWith(member_path, ext.GetValue<string>())) {
      return true;
    }
  }
  return false;
}

} // namespace duckdb
