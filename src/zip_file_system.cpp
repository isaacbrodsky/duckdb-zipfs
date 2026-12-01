#include "zip_file_system.hpp"
#include "utils.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/file_opener.hpp"
#include "duckdb/function/scalar/string_common.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

//------------------------------------------------------------------------------
// Zip Utilities
//------------------------------------------------------------------------------

// Split a zip path into the path to the archive and the path within the archive
static pair<string, string> SplitArchivePath(ClientContext &context,
                                             const string &path) {
  Value zipfs_split_value = Value(LogicalType::VARCHAR);
  context.TryGetCurrentSetting("zipfs_split", zipfs_split_value);

  if (!zipfs_split_value.IsNull()) {
    auto zipfs_split_str = zipfs_split_value.GetValue<string>();

    const auto zip_path =
        std::search(path.begin(), path.end(), zipfs_split_str.begin(),
                    zipfs_split_str.end());

    const auto suffix_found = zip_path != path.end();
    const auto suffix_path =
        suffix_found
            ? zip_path + UnsafeNumericCast<int64_t>(zipfs_split_str.size())
            : zip_path;

    if (suffix_path == path.end()) {
      // Glob entire zip file by default
      return {string(path.begin(),
                     path.end() - (suffix_found ? zipfs_split_str.size() : 0)),
              "**"};
    }

    // If there is a slash after the last .zip, we need to remove everything
    // after that
    auto archive_path =
        string(path.begin(),
               suffix_path - (suffix_found ? zipfs_split_str.size() : 0));
    auto file_path =
        string(suffix_path + (*suffix_path == '/' ? 1 : 0), path.end());
    return {archive_path, file_path};
  } else {
    Value zipfs_extension_value = ".zip";
    context.TryGetCurrentSetting("zipfs_extension", zipfs_extension_value);

    auto zipfs_extension_str = zipfs_extension_value.GetValue<string>();

    const auto zip_path =
        std::search(path.begin(), path.end(), zipfs_extension_str.begin(),
                    zipfs_extension_str.end());

    if (zip_path == path.end()) {
      throw IOException("Could not find a '%s' archive to open in: '%s'",
                        zipfs_extension_str.c_str(), path);
    }

    const auto suffix_path =
        zip_path + UnsafeNumericCast<int64_t>(zipfs_extension_str.size());

    if (suffix_path == path.end()) {
      // Glob entire zip file by default
      return {path, "**"};
    }

    if (*suffix_path == '/') {
      // If there is a slash after the last .zip, we need to remove everything
      // after that
      auto archive_path = string(path.begin(), suffix_path);
      auto file_path = string(suffix_path + 1, path.end());
      return {archive_path, file_path};
    }

    throw IOException(
        "Could not find valid path within '%s' archive to open in: '%s'",
        zipfs_extension_str.c_str(), path);
  }
}

//------------------------------------------------------------------------------
// Zip File Handle
//------------------------------------------------------------------------------

void ZipFileHandle::Close() { inner_handle->Close(); }

//------------------------------------------------------------------------------
// Streaming Zip File Handle (compressed / DEFLATE members)
//------------------------------------------------------------------------------

StreamingZipFileHandle::~StreamingZipFileHandle() {
  CloseStream();
  if (zip) {
    mz_zip_reader_end(zip);
    delete zip;
    zip = nullptr;
  }
}

void StreamingZipFileHandle::Close() {
  CloseStream();
  if (zip) {
    mz_zip_reader_end(zip);
    delete zip;
    zip = nullptr;
  }
  if (inner_handle) {
    inner_handle->Close();
  }
}

void StreamingZipFileHandle::CloseStream() {
  if (iter) {
    mz_zip_reader_extract_iter_free(iter);
    iter = nullptr;
  }
}

void StreamingZipFileHandle::InitStream() {
  CloseStream();
  iter = mz_zip_reader_extract_iter_new(zip, file_index, 0);
  if (!iter) {
    throw IOException("Could not start streaming zip entry: %s",
                      mz_zip_get_error_string(mz_zip_get_last_error(zip)));
  }
  stream_pos = 0;
}

void StreamingZipFileHandle::ReadInto(void *buffer, idx_t nr_bytes,
                                      idx_t location) {
  std::lock_guard<std::mutex> lock(stream_lock);

  // Non-seekable: DuckDB reads compressed members forward. A backward location
  // (rare: e.g. the JSON reader re-reading the start after sniffing) restarts
  // inflation from the beginning and skips forward.
  if (!iter || location < stream_pos) {
    InitStream();
  }

  // Skip forward to the requested location by inflating and discarding.
  while (stream_pos < location) {
    auto want = MinValue<idx_t>(UnsafeNumericCast<idx_t>(ZIP_BLOCK_SIZE),
                                location - stream_pos);
    size_t got = mz_zip_reader_extract_iter_read(iter, scratch.get(), want);
    if (got == 0) {
      throw IOException("Failed to read zip entry: %s",
                        mz_zip_get_error_string(mz_zip_get_last_error(zip)));
    }
    stream_pos += UnsafeNumericCast<idx_t>(got);
  }

  // Read the requested range.
  idx_t total = 0;
  auto out = static_cast<char *>(buffer);
  while (total < nr_bytes) {
    size_t got = mz_zip_reader_extract_iter_read(
        iter, out + total, UnsafeNumericCast<size_t>(nr_bytes - total));
    if (got == 0) {
      throw IOException("Failed to read zip entry: %s",
                        mz_zip_get_error_string(mz_zip_get_last_error(zip)));
    }
    total += UnsafeNumericCast<idx_t>(got);
  }
  stream_pos += total;
}

//------------------------------------------------------------------------------
// Zip File System
//------------------------------------------------------------------------------

bool ZipFileSystem::CanHandleFile(const string &fpath) {
  // TODO: Check that we can seek into the file
  return fpath.size() > 6 && fpath.substr(0, 6) == "zip://";
}

size_t FileSystemZipReadFunc(void *pOpaque, mz_uint64 file_ofs, void *pBuf,
                             size_t n) {
  FileHandle *handle = (FileHandle *)pOpaque;
  if (file_ofs >= handle->GetFileSize()) {
    return 0;
  }
  handle->Seek(UnsafeNumericCast<idx_t>(file_ofs));
  return UnsafeNumericCast<size_t>(handle->Read(pBuf, n));
}

static constexpr idx_t ZIP_LOCAL_HEADER_SIZE = 30;

// Offset of a stored member's data: read the local header at m_local_header_ofs
// to skip its name/extra fields (which the central directory does not resolve),
// returning false if the header or data run past EOF.
static bool StoredMemberDataOffset(FileHandle &inner,
                                   const mz_zip_archive_file_stat &stat,
                                   idx_t file_size, idx_t *out_offset) {
  idx_t header_ofs = UnsafeNumericCast<idx_t>(stat.m_local_header_ofs);
  if (file_size < ZIP_LOCAL_HEADER_SIZE ||
      header_ofs > file_size - ZIP_LOCAL_HEADER_SIZE) {
    return false;
  }
  data_t lh[ZIP_LOCAL_HEADER_SIZE];
  inner.Read(lh, sizeof(lh), header_ofs);
  // Local file header signature "PK\3\4".
  if (lh[0] != 0x50 || lh[1] != 0x4b || lh[2] != 0x03 || lh[3] != 0x04) {
    return false;
  }
  uint16_t name_len = UnsafeNumericCast<uint16_t>(lh[26] | (lh[27] << 8));
  uint16_t extra_len = UnsafeNumericCast<uint16_t>(lh[28] | (lh[29] << 8));
  idx_t data_off = header_ofs + ZIP_LOCAL_HEADER_SIZE + name_len + extra_len;
  if (data_off > file_size ||
      UnsafeNumericCast<idx_t>(stat.m_uncomp_size) > file_size - data_off) {
    return false;
  }
  *out_offset = data_off;
  return true;
}

unique_ptr<FileHandle>
ZipFileSystem::OpenFile(const string &path, FileOpenFlags flags,
                        optional_ptr<FileOpener> opener) {
  if (!flags.OpenForReading() || flags.OpenForWriting()) {
    throw IOException("Zip file system can only open for reading");
  }

  // Get the path to the zip file
  auto context = FileOpener::TryGetClientContext(opener);
  if (!context) {
    throw IOException("No context for zip file system");
  }
  const auto paths = SplitArchivePath(*context, path.substr(6));
  const auto &zip_path = paths.first;
  const auto &file_path = paths.second;

  // Now we need to find the file within the zip file and return out file handle
  auto &fs = FileSystem::GetFileSystem(*context);
  auto handle = fs.OpenFile(zip_path, flags);
  if (!handle) {
    throw IOException("Failed to open file: %s", zip_path);
  }

  if (file_path.empty()) {
    return handle;
  }

  auto normalized_file_path = StringUtil::Replace(
      file_path, fs.PathSeparator(file_path), ZIP_SEPARATOR);

  if (!handle->CanSeek()) {
    // TODO: Buffer?
    throw IOException("Cannot seek");
  }

  idx_t size = handle->GetFileSize();

  // The central-directory reader must stay alive for streaming (compressed)
  // members because the extract iterator reads through it, so it is heap
  // allocated and either freed here (stored / error paths) or handed to and
  // owned by the StreamingZipFileHandle.
  auto zip = make_uniq<mz_zip_archive>();
  mz_zip_zero_struct(zip.get());
  zip->m_pRead = &FileSystemZipReadFunc;
  zip->m_pIO_opaque = handle.get();
  try {
    mz_uint zip_flags = 0;

    if (!mz_zip_reader_init(zip.get(), size, zip_flags)) {
      throw IOException(
          "Could not open as zip file: %s",
          mz_zip_get_error_string(mz_zip_get_last_error(zip.get())));
    }

    mz_uint file_index = 0;
    auto locate_failed =
        mz_zip_reader_locate_file_v2(zip.get(), normalized_file_path.c_str(),
                                     nullptr, 0, &file_index) == MZ_FALSE;
    if (locate_failed) {
      throw IOException("Failed to find file: %s", normalized_file_path);
    }

    mz_zip_archive_file_stat file_stat = {0};
    auto stat_failed =
        mz_zip_reader_file_stat(zip.get(), file_index, &file_stat) == MZ_FALSE;

    if (stat_failed) {
      throw IOException(
          "Problem stat-ing file within archive: %s",
          mz_zip_get_error_string(mz_zip_get_last_error(zip.get())));
    }
    if ((file_stat.m_method) && (file_stat.m_method != MZ_DEFLATED)) {
      throw IOException("Unknown compression method");
    }
    if (file_stat.m_is_encrypted) {
      throw IOException(
          "Encrypted file: Use CREATE SECRET (TYPE zip, PASSWORD '...', SCOPE "
          "'archive://....'); and then try again with archive:// URL scheme.");
    }

    // Serve stored members through a seekable windowed handle to keep DuckDB's
    // ranged reads; compressed members stream (non-seekable) below.
    idx_t data_offset;
    if (file_stat.m_method == 0 && !file_stat.m_is_encrypted &&
        StoredMemberDataOffset(*handle, file_stat, size, &data_offset)) {
      mz_zip_reader_end(zip.get());
      return make_uniq<WindowedZipFileHandle>(
          *this, path, flags, std::move(handle), file_stat, data_offset);
    }

    // Random-access formats (parquet, ...) need real seeks: inflate once.
    if (NeedsRandomAccess(*context, normalized_file_path)) {
      auto read_buf = make_uniq_array2<data_t>(file_stat.m_uncomp_size);
      if (!mz_zip_reader_extract_to_mem(zip.get(), file_index, read_buf.get(),
                                        file_stat.m_uncomp_size, 0)) {
        throw IOException(
            "Failed to extract zip entry: %s",
            mz_zip_get_error_string(mz_zip_get_last_error(zip.get())));
      }
      mz_zip_reader_end(zip.get());
      return make_uniq<BufferedZipFileHandle>(*this, path, flags,
                                              std::move(handle), file_stat,
                                              std::move(read_buf));
    }

    // Compressed member: hand the still-open reader to the streaming handle,
    // which owns it and the extract iterator for the rest of its lifetime.
    return make_uniq<StreamingZipFileHandle>(*this, path, flags,
                                             std::move(handle), file_stat,
                                             zip.release(), file_index);
  } catch (Exception &ex) {
    mz_zip_reader_end(zip.get());
    throw;
  }
}

void ZipFileSystem::Read(FileHandle &handle, void *buffer, int64_t nr_bytes,
                         idx_t location) {
  auto &t_handle = handle.Cast<ZipFileHandle>();
  auto remaining_bytes = t_handle.file_stat.m_uncomp_size - location;
  auto to_read = MinValue(UnsafeNumericCast<idx_t>(nr_bytes), remaining_bytes);
  t_handle.ReadInto(buffer, to_read, location);
}

int64_t ZipFileSystem::Read(FileHandle &handle, void *buffer,
                            int64_t nr_bytes) {
  auto &t_handle = handle.Cast<ZipFileHandle>();
  auto position = t_handle.seek_offset;
  auto remaining_bytes = t_handle.file_stat.m_uncomp_size - position;
  auto to_read = MinValue(UnsafeNumericCast<idx_t>(nr_bytes), remaining_bytes);
  t_handle.ReadInto(buffer, to_read, position);
  t_handle.seek_offset += to_read;
  return to_read;
}

int64_t ZipFileSystem::GetFileSize(FileHandle &handle) {
  auto &t_handle = handle.Cast<ZipFileHandle>();
  return UnsafeNumericCast<int64_t>(t_handle.file_stat.m_uncomp_size);
}

void ZipFileSystem::Seek(FileHandle &handle, idx_t location) {
  auto &t_handle = handle.Cast<ZipFileHandle>();
  t_handle.seek_offset = location;
}

void ZipFileSystem::Reset(FileHandle &handle) {
  auto &t_handle = handle.Cast<ZipFileHandle>();
  t_handle.seek_offset = 0;
}

idx_t ZipFileSystem::SeekPosition(FileHandle &handle) {
  auto &t_handle = handle.Cast<ZipFileHandle>();
  return t_handle.seek_offset;
}

bool ZipFileSystem::CanSeek() { return true; }

timestamp_t ZipFileSystem::GetLastModifiedTime(FileHandle &handle) {
  auto &t_handle = handle.Cast<ZipFileHandle>();
  auto &inner_handle = *t_handle.inner_handle;
  return inner_handle.file_system.GetLastModifiedTime(inner_handle);
}

FileType ZipFileSystem::GetFileType(FileHandle &handle) {
  auto &t_handle = handle.Cast<ZipFileHandle>();
  auto &inner_handle = *t_handle.inner_handle;
  return inner_handle.file_system.GetFileType(inner_handle);
}

bool ZipFileSystem::OnDiskFile(FileHandle &handle) {
  auto &t_handle = handle.Cast<ZipFileHandle>();
  return t_handle.inner_handle->OnDiskFile();
}

vector<OpenFileInfo> ZipFileSystem::Glob(const string &path,
                                         FileOpener *opener) {
  // Remove the "zip://" prefix
  auto context = FileOpener::TryGetClientContext(opener);
  if (!context) {
    throw IOException("No context for zip file system");
  }
  auto &fs = FileSystem::GetFileSystem(*context);
  const auto parts = SplitArchivePath(*context, path.substr(6));
  auto &zip_path = parts.first;
  const auto has_glob = FileSystem::HasGlob(zip_path);
  auto &file_path = parts.second;

  // Get matching zip files
  vector<OpenFileInfo> matching_zips;
  if (has_glob) {
    matching_zips = fs.GlobFiles(zip_path, FileGlobOptions::DISALLOW_EMPTY);
  } else {
    // Normally, GlobFiles would be safe. However, when
    // there is no glob, we don't call it because it can mangle https:// URLs
    // (converting slashes into backslashes.)
    matching_zips = {OpenFileInfo(zip_path)};
  }

  Value zipfs_split_value = Value(LogicalType::VARCHAR);
  context->TryGetCurrentSetting("zipfs_split", zipfs_split_value);

  auto extension =
      !zipfs_split_value.IsNull() ? zipfs_split_value.GetValue<string>() : "";

  vector<OpenFileInfo> result;
  for (const auto &curr_zip : matching_zips) {
    if (!FileSystem::HasGlob(file_path)) {
      // No glob pattern in the file path, just return the file path
      result.push_back("zip://" + curr_zip.path + extension + ZIP_SEPARATOR +
                       file_path);
      continue;
    }

    auto pattern_parts = StringUtil::Split(file_path, ZIP_SEPARATOR);
    // TODO: We may want to detect globbing into a nested zip file and reject.

    // Given the path to the zip file, open it
    auto archive_handle = fs.OpenFile(curr_zip, FileFlags::FILE_FLAGS_READ);
    if (!archive_handle) {
      continue; // Skip invalid zip files
    }
    if (!archive_handle->CanSeek()) {
      continue; // Skip unseekable files
    }

    idx_t size = archive_handle->GetFileSize();

    mz_zip_archive zip;
    mz_zip_zero_struct(&zip);
    zip.m_pRead = &FileSystemZipReadFunc;
    zip.m_pIO_opaque = archive_handle.get();

    string zip_filename;
    const size_t MAX_FILENAME_LEN = 65536; // = 2**16
    zip_filename.reserve(1024);
    try {
      mz_uint flags = 0;

      if (!mz_zip_reader_init(&zip, size, flags)) {
        throw IOException("Could not open as zip file: %s",
                          mz_zip_get_error_string(mz_zip_get_last_error(&zip)));
      }

      mz_uint i, files;

      files = mz_zip_reader_get_num_files(&zip);

      for (i = 0; i < files; i++) {
        mz_zip_clear_last_error(&zip);

        if (mz_zip_reader_is_file_a_directory(&zip, i))
          continue;

        mz_zip_validate_file(&zip, i, MZ_ZIP_FLAG_VALIDATE_HEADERS_ONLY);

        if (mz_zip_reader_is_file_encrypted(&zip, i))
          continue;

        mz_zip_clear_last_error(&zip);

        mz_uint filename_size = mz_zip_reader_get_filename(&zip, i, nullptr, 0);
        // NOTE: filename_size already contains +1 for the leading \0
        // Double filename capacity/length until it's enough or larger than
        // 2**16, where 2**16 should be the max filename length in zip files.
        if (filename_size > zip_filename.capacity()) {
          size_t new_capacity =
              zip_filename.capacity() > 0 ? zip_filename.capacity() : 1;
          while (new_capacity < filename_size) {
            new_capacity *= 2;
            if (new_capacity > MAX_FILENAME_LEN) {
              throw IOException("Filename too long");
            }
          }
          zip_filename.reserve(new_capacity);
        }
        zip_filename.resize(filename_size - 1);
        mz_zip_reader_get_filename(&zip, i, &zip_filename[0], filename_size);

        if (auto err = mz_zip_get_last_error(&zip)) {
          throw IOException("Problem getting filename: %s",
                            mz_zip_get_error_string(err));
        }

        auto entry_parts = StringUtil::Split(zip_filename, ZIP_SEPARATOR);

        if (entry_parts.size() < pattern_parts.size()) {
          // This entry is not deep enough to match the pattern
          continue;
        }

        // Check if the pattern matches the entry
        bool match = true;
        for (idx_t i = 0; i < pattern_parts.size(); i++) {
          const auto &pp = pattern_parts[i];
          const auto &ep = entry_parts[i];

          if (pp == "**") {
            // We only allow crawl's to be at the end of the pattern
            if (i != pattern_parts.size() - 1) {
              throw NotImplementedException(
                  "Recursive globs are only supported at the end of zip file "
                  "path patterns");
            }
            // Otherwise, everything else is a match
            match = true;
            break;
          }

          if (!duckdb::Glob(ep.c_str(), ep.size(), pp.c_str(), pp.size())) {
            // Not a match
            match = false;
            break;
          }

          if (i == pattern_parts.size() - 1 &&
              entry_parts.size() > pattern_parts.size()) {
            // If the entry is deeper than the pattern (and we havent hit a **),
            // then it is not a match
            match = false;
            break;
          }
        }

        if (match) {
          auto entry_path = "zip://" + curr_zip.path + extension +
                            ZIP_SEPARATOR + zip_filename;
          // Cache here???
          result.push_back(entry_path);
        }
      }

      mz_zip_reader_end(&zip);
    } catch (Exception &ex) {
      mz_zip_reader_end(&zip);
      throw;
    }
  }

  return result;
}

bool ZipFileSystem::FileExists(const string &filename,
                               optional_ptr<FileOpener> opener) {
  // Remove the "zip://" prefix
  auto context = FileOpener::TryGetClientContext(opener);
  if (!context) {
    throw IOException("No context for zip file system");
  }
  const auto parts = SplitArchivePath(*context, filename.substr(6));
  auto &zip_path = parts.first;
  auto &file_path = parts.second;

  auto &fs = FileSystem::GetFileSystem(*context);
  // Do not pass opener here, as it will crash later.
  if (!fs.FileExists(zip_path)) {
    return false;
  }

  auto normalized_file_path = StringUtil::Replace(
      file_path, fs.PathSeparator(file_path), ZIP_SEPARATOR);

  auto handle = fs.OpenFile(zip_path, FileOpenFlags::FILE_FLAGS_READ);
  if (!handle) {
    return false;
  }

  if (!handle->CanSeek()) {
    // TODO: Buffer?
    return false;
  }

  idx_t size = handle->GetFileSize();

  mz_zip_archive zip;
  mz_zip_zero_struct(&zip);
  zip.m_pRead = &FileSystemZipReadFunc;
  zip.m_pIO_opaque = handle.get();
  try {
    mz_uint zip_flags = 0;

    if (!mz_zip_reader_init(&zip, size, zip_flags)) {
      return false;
    }

    mz_uint file_index = 0;
    auto locate_failed =
        mz_zip_reader_locate_file_v2(&zip, normalized_file_path.c_str(),
                                     nullptr, 0, &file_index) == MZ_FALSE;
    if (locate_failed) {
      mz_zip_reader_end(&zip);
      return false;
    }

    mz_zip_archive_file_stat file_stat = {0};
    auto stat_failed =
        mz_zip_reader_file_stat(&zip, file_index, &file_stat) == MZ_FALSE;

    if (stat_failed) {
      mz_zip_reader_end(&zip);
      return false;
    }
    if ((file_stat.m_method) && (file_stat.m_method != MZ_DEFLATED)) {
      mz_zip_reader_end(&zip);
      return false;
    }

    mz_zip_reader_end(&zip);

    return true;
  } catch (Exception &ex) {
    mz_zip_reader_end(&zip);
    throw;
  }
}

} // namespace duckdb
