This directory contains example zip files to use with testing the extension.

## Contents listing

```
$ unzip -l a.zip
Archive:  a.zip
  Length      Date    Time    Name
---------  ---------- -----   ----
        0  03-29-2025 00:30   nested_dir/
       26  03-29-2025 00:35   nested_dir/some_file.jsonl
       12  01-17-2025 18:45   nested_dir/some_file.csv
       24  01-17-2025 15:22   a.csv
       26  03-29-2025 00:35   a.jsonl
       11  01-17-2025 18:45   b.csv
       26  03-29-2025 00:35   b.jsonl
---------                     -------
      125                     7 files
```

```
$ tar tvvzf a.tar.gz
drwxr-xr-x  0 isaac  staff       0 Mar 29 00:30 nested_dir/
-rw-r--r--  0 isaac  staff      26 Mar 29 00:35 nested_dir/some_file.jsonl
-rw-r--r--  0 isaac  staff      12 Jan 17 18:45 nested_dir/some_file.csv
-rw-r--r--  0 isaac  staff      24 Jan 17 15:22 a.csv
-rw-r--r--  0 isaac  staff      26 Mar 29 00:35 a.jsonl
-rw-r--r--  0 isaac  staff      11 Jan 17 18:45 b.csv
-rw-r--r--  0 isaac  staff      26 Mar 29 00:35 b.jsonl
Archive Format: POSIX ustar format,  Compression: gzip
```

```
$ unzip -l b.zip
Archive:  b.zip
  Length      Date    Time    Name
---------  ---------- -----   ----
        0  03-29-2025 00:30   nested_dir/
       26  03-29-2025 00:35   nested_dir/some_file.jsonl
       12  01-17-2025 18:45   nested_dir/some_file.csv
       24  01-17-2025 15:22   a.csv
       26  03-29-2025 00:35   a.jsonl
       11  01-17-2025 18:45   b.csv
       26  03-29-2025 00:35   b.jsonl
---------                     -------
      125                     7 files
```

```
$ unzip -l csv_only.zip
Archive:  csv_only.zip
  Length      Date    Time    Name
---------  ---------- -----   ----
        0  03-29-2025 00:30   nested_dir/
       12  01-17-2025 18:45   nested_dir/some_file.csv
       24  01-17-2025 15:22   a.csv
       11  01-17-2025 18:45   b.csv
---------                     -------
       47                     4 files
```

```
$ unzip -l empty.zip
Archive:  empty.zip
warning [empty.zip]:  zipfile is empty
```

```
$ unzip -l csv_gz.zip
Archive:  csv_gz.zip
  Length      Date    Time    Name
---------  ---------- -----   ----
       50  01-17-2025 15:22   a.csv.gz
       37  01-17-2025 18:45   b.csv.gz
---------                     -------
       87                     2 files
```

`examples/big/big.zip` was generated with:
```py
import zipfile
with zipfile.ZipFile('big.zip', 'w') as zf:
    for i in range(2500):
        zf.writestr(f'big_dir/{i}.txt', b'hello')
```

Password is `password`
```
$ unzip -l passworded.zip
Archive:  passworded.zip
  Length      Date    Time    Name
---------  ---------- -----   ----
       14  09-19-2026 20:20   secret_file.csv
---------                     -------
       14                     1 file
```

```
% 7zz l encrypted_header.7z -psecret123

7-Zip (z) 26.03 (arm64) : Copyright (c) 1999-2026 Igor Pavlov : 2026-09-03
 64-bit arm_v:8.5-A locale=en_US.UTF-8 Threads:10 OPEN_MAX:4096, ASM

Scanning the drive for archives:
1 file, 240 bytes (1 KiB)

Listing archive: encrypted_header.7z

--
Path = encrypted_header.7z
Type = 7z
Physical Size = 240
Headers Size = 224
Method = LZMA2:12 7zAES
Solid = -
Blocks = 1

   Date      Time    Attr         Size   Compressed  Name
------------------- ----- ------------ ------------  ------------------------
2026-09-20 14:35:33 ....A           12           16  file_name_secret.csv
------------------- ----- ------------ ------------  ------------------------
2026-09-20 14:35:33                 12           16  1 files
```

The archives below test entry name decoding and CRC checking. No stock zipper
writes them as they are: each was made with a Python script that wrote the raw
name bytes, extra fields and CRCs given below. Entries with method 8 are
deflated, entries with method 0 are stored.

`cp437_names.zip` has two names in code page 437 without the UTF-8 flag (general
purpose bit 11), as Windows' built-in zipper writes them, next to one UTF-8 name
that sets the flag. Python's `zipfile` decodes unflagged names as CP437 too:

```
$ python3 -c "import zipfile; [print(hex(i.flag_bits), i.compress_type, i.orig_filename.encode('cp437'), i.filename) for i in zipfile.ZipFile('cp437_names.zip').infolist()]"
0x0 8 b'H\x94rschwag.csv' Hörschwag.csv
0x0 0 b'Gr\x81\xe1e.csv' Grüße.csv
0x800 8 b'utf8_flagged_\x81.csv' utf8_flagged_ü.csv
```

| Entry                | Contents                   |
|----------------------|----------------------------|
| `Hörschwag.csv`      | `id,ort\n1,Hörschwag\n`    |
| `Grüße.csv`          | `id\n2\n`                  |
| `utf8_flagged_ü.csv` | `id\n3\n`                  |

`unicode_path.zip` has two unflagged legacy names, each with an Info-ZIP Unicode
Path extra field (0x7075: version 1, CRC-32 of the legacy name, UTF-8 name), as
WinRAR, 7-Zip and Info-ZIP write them:

- `Łódź.csv` (contents `id\n1\n`) is stored in CP852 as `9d a2 64 ab 2e 63 73 76`,
  which CP437 would read as `¥ód½.csv`. Its field has the matching CRC and the
  name `Łódź.csv`, so that is the name to expect.
- `Grüße.csv` (contents `id\n2\n`) is stored in CP437. Its field claims
  `WRONG.csv` with a CRC for a different name (a stale field), so the field must
  be ignored and the name decoded as CP437.

```
$ python3 -c "import zipfile; [print(i.filename, i.extra.hex()) for i in zipfile.ZipFile('unicode_path.zip').infolist()]"
Łódź.csv 75701000018d0c0922c581c3b364c5ba2e637376
Grüße.csv 75700e0001a9a7b35557524f4e472e637376
```

`malformed_extra.zip` has one stored entry, `Fehlerü.csv` (contents `4\n`), named
in CP437 without the UTF-8 flag. Its extra field is the 6 bytes
`75 70 10 00 01 00`: a Unicode Path header that declares 16 bytes of data when
only 2 follow. The field must be ignored and the name decoded as CP437. Python's
`zipfile` refuses the archive:

```
$ python3 -c "import zipfile; zipfile.ZipFile('malformed_extra.zip')"
zipfile.BadZipFile: Corrupt extra field 7075 (size=16)
```

`corrupt/bad_crc.zip` has two deflated entries. `bad_crc.csv` (contents `5\n`)
records the CRC-32 `0xefbeadde` in both headers instead of the real
`0x033d3957`, so reading it must fail. `good.csv` (contents `6\n`) is intact.
It sits in `corrupt/` so that tests globbing `examples/*.zip` do not pick it
up and hit its CRC error first:

```
$ unzip -t corrupt/bad_crc.zip
Archive:  corrupt/bad_crc.zip
    testing: bad_crc.csv              bad CRC 033d3957  (should be efbeadde)
    testing: good.csv                 OK
At least one error was detected in corrupt/bad_crc.zip.
```

`name_collision.zip` has two stored, unflagged entries whose names are easy to
mix up. `é.csv` (contents `id\n1\n`) is stored in CP437 as `82 2e 63 73 76`.
`├⌐.csv` (contents `id\n2\n`) is stored as `c3 a9 2e 63 73 76`, which is also the
UTF-8 for `é.csv`. Its Unicode Path field names it `├⌐.csv`, its CP437 reading.
Opening `é.csv` must return the first entry, not the second one whose stored
bytes match. It was generated with:

```py
import struct
import sys
import zipfile
import zlib


class RawNameInfo(zipfile.ZipInfo):
    """A ZipInfo whose name is written as the given raw bytes, without bit 11."""

    def __init__(self, raw, unicode_path=None):
        super().__init__(raw.decode("cp437"), date_time=(1980, 1, 1, 0, 0, 0))
        self.raw = raw
        if unicode_path is not None:
            utf8 = unicode_path.encode("utf-8")
            data = struct.pack("<BI", 1, zlib.crc32(raw)) + utf8
            self.extra = struct.pack("<HH", 0x7075, len(data)) + data

    def _encodeFilenameFlags(self):
        return self.raw, self.flag_bits & ~0x800


with zipfile.ZipFile(sys.argv[1], "w", zipfile.ZIP_STORED) as zf:
    # Stored in CP437, decodes to "é.csv".
    zf.writestr(RawNameInfo(b"\x82.csv"), b"id\n1\n")
    # Stored as the bytes of UTF-8 "é.csv", with a Unicode Path field that
    # names it "├⌐.csv" (its CP437 reading), so it lists as "├⌐.csv".
    zf.writestr(RawNameInfo(b"\xc3\xa9.csv", "├⌐.csv"), b"id\n2\n")
```

Run it as `python3 make_name_collision.py name_collision.zip`.

```
$ python3 -c "import zipfile; [print(hex(i.flag_bits), i.orig_filename.encode('cp437'), i.filename) for i in zipfile.ZipFile('name_collision.zip').infolist()]"
0x0 b'\x82.csv' é.csv
0x0 b'\xc3\xa9.csv' ├⌐.csv
```
