# parquet-integrity-check

Find out whether a Parquet file is intact (footer, page checksums, column statistics) without pyarrow and without loading the data.

[![Checks](https://github.com/bde-labs/parquet-integrity-check/actions/workflows/checks.yml/badge.svg)](https://github.com/bde-labs/parquet-integrity-check/actions/workflows/checks.yml) ![Python 3.9+](https://img.shields.io/badge/python-3.9%2B-blue) ![Zero Dependencies](https://img.shields.io/badge/dependencies-none-brightgreen) ![MIT License](https://img.shields.io/badge/license-MIT-green)

## Quickstart

Run directly with `uvx` or install with `pipx` (Python 3.9+, zero dependencies):

```sh
# Run without installing
uvx --from git+https://github.com/bde-labs/parquet-integrity-check parquet-integrity-check path/to/file.parquet

# Or install as a CLI command
pipx install git+https://github.com/bde-labs/parquet-integrity-check
parquet-integrity-check path/to/file.parquet

# Or clone the repository and run the module on the bundled synthetic samples
git clone https://github.com/bde-labs/parquet-integrity-check.git && cd parquet-integrity-check
python3 -B samples/make_samples.py nocrc > nocrc.parquet
python3 -B -m parquet_integrity_check nocrc.parquet
bash check
```

Output of `python3 -B -m parquet_integrity_check nocrc.parquet` (exit code 0):

```text
warning crc-absent file: 2 of 2 pages carry no crc, so this tool cannot verify them
pages=2 with_crc=0 without_crc=2
findings: 0 errors, 1 warnings
```

A small offline tool that opens one Parquet file (the column-store format many price-history files use) and answers three plain questions without loading the data. Is the skeleton of the file intact? Do the pages that carry a checksum still match it, and how many carry none? Do the saved minimum, maximum and null counts of each column follow the format's own rules? It only reads the file: it never writes or repairs anything, never opens a network connection and needs no pyarrow.

## What a result means

- This checks structure, checksums and summary values, not the data itself. A clean result does not mean the values are right.
- A file without page checksums (CRCs) cannot be verified by this tool. Many writers, including pyarrow by default, write no page checksums unless asked. The tool reports such a file with one `crc-absent` warning and exit 0, and a bit flipped in a page of such a file goes undetected. The tests show this: the same bit flip is reported as `crc-mismatch` in the `crc` sample and not reported in the `nocrc` sample.
- The float rules are the format's rules for columns with the default column order (`TYPE_ORDER`). Columns with another order are skipped by those rules.
- Field numbers are read from `parquet.thrift` (parquet-format commit `6f879257`, Nov 22, 2026). The Thrift compact protocol is read from its public description, and no code was copied from any Parquet library.
- The samples are made-up price rows written by `samples/make_samples.py` with the standard library only (pyarrow was not used and is not a dependency), so they show that the tool follows the format's rules, not what any particular writer produces. A scratch run on one pyarrow 26.0.1 file (Nov 27, 2026) matched `zlib.crc32` of the compressed page bytes for dictionary and v2 pages; other writers were not checked.

## Run

From this folder: `python3 -B -m parquet_integrity_check PARQUET_FILE` (use `-` to read standard input). `bash check` runs the unit tests and the samples, offline. The `.parquet` samples are binary, so they are not stored in the repository: the tests and `check` build them in a temporary directory. To write one yourself: `python3 -B samples/make_samples.py NAME > NAME.parquet` for `crc`, `nocrc`, `nan_only` or `no_null_count`.

## Output and exit codes

One line per finding, `SEVERITY CHECK-ID LOCATION: message`, where the location is `file`, `rg<i>` or `rg<i>.<column>` (plus ` page@<offset>` for a page). Then `pages=N with_crc=N without_crc=N` and `findings: E errors, W warnings`. Exit 1 if there is any error, 0 otherwise. A file that does not start with `PAR1` prints one `error footer` line and exits 2. An unreadable or too large file (over 64,000,000 bytes) or a bad command line exits 2 with one line on standard error. A file whose last four bytes are `PARE` (encrypted footer) prints one `encrypted-footer` warning, nothing else is checked, and the exit code is 0.

## Checks

| Check id | Severity | Meaning |
|---|---|---|
| `footer` | error | The file does not end with `PAR1`, the footer length does not fit, the footer does not parse, the row groups hold a different number of rows than the file says, or a row group has a different number of column chunks than the schema has leaf columns. |
| `page-walk` | error | The pages of a column chunk, walked from `dictionary_page_offset` (when greater than 0) or `data_page_offset`, do not end exactly where `total_compressed_size` says. |
| `crc-mismatch` | error | A page carries a `crc` and `zlib.crc32` of its compressed bytes (after the header) is different. |
| `crc-absent` | warning | One per file when some pages carry no `crc`. |
| `float-stats` | error or warning | FLOAT or DOUBLE column, default order: error for a NaN `min_value` or `max_value`, a wrong byte length, or a min or max written when every value is NaN or null; warning for a `max_value` of -0.0 or a `min_value` of +0.0. |
| `nan-count-missing` | warning | FLOAT or DOUBLE column without `nan_count`, so readers must assume NaN may be present. |
| `null-count-absent` | warning | `null_count` is absent; absent means unknown, never zero. |
| `null-count-range` | error | `null_count` is negative or greater than the chunk's `num_values`. |

Not read or checked: values, column and offset indexes, bloom filters, encrypted columns, nested-column row counts.

## Contributing

Bug reports, new made-up sample files and rule corrections that cite `parquet.thrift` or the Parquet format specification are welcome.
Open an issue at https://github.com/bde-labs/parquet-integrity-check/issues or start a thread at https://github.com/bde-labs/parquet-integrity-check/discussions.
Run `bash check` before you send a pull request; it must exit 0.
