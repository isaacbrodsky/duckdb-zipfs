#pragma once

#include "duckdb.hpp"

#ifdef ENABLE_LIBARCHIVE

#include <archive.h>
#include "duckdb/main/context.hpp"

#endif

namespace duckdb {

unique_ptr<BaseSecret> CreateZipSecretFunction(ClientContext &context,
                                               CreateSecretInput &input);

#ifdef ENABLE_LIBARCHIVE
void RegisterPassphrasesToArchive(Context &context, const string &archivePath,
                                  struct archive *archive);
#endif

} // namespace duckdb
