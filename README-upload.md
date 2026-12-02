# Preservica Mass Upload

The `preservica_upload` command uploads files and creates entities in Preservica
using instructions from a spreadsheet. See the [project overview](README.md)
or the [modify guide](README-modify.md) for bulk updates to existing entities.
Available operations depend on your Preservica environment.

## Quick start

```bash
pip install -U preservica_mass_modify
preservica_upload /path/to/uploads.xlsx -u user -s yourtenant.preservica.com --dummy
```

Review the output before running without `--dummy`. Dummy mode does not perform
uploads or create entities; it is not a full end-to-end ingest test. In
particular, a dry run cannot create an SO reference for later `Use Parent` rows.

Alternatively, authenticate with a credentials file:

```bash
preservica_upload /path/to/uploads.xlsx --use-credentials /path/to/credentials.properties
```

`--use-credentials` without a path uses `credentials.properties` in the current
working directory. With username/server authentication, the CLI prompts for a
password; `--use-keyring`, `--save-password` and `--keyring-service` configure
keyring use. See `preservica_upload --help` for the full list of options.

## Input spreadsheet

The dataframe loader accepts `.xlsx`, `.csv`, `.ods`, `.json` and `.xml`;
ODS requires `odfpy`. The CLI requires an existing input file and metadata
directory. Headers are case-sensitive by default.
With `--column-sensitivity`, column names must be unique ignoring case;
identifier keys retain their original case.

Date and time values written to XML are rounded to milliseconds (ties to even).
Timezone offsets are preserved; UTC and timezone-naive values use `Z`.
Use `--date-headers` to identify text columns to parse as dates.

Default columns:

| Column | Purpose |
| --- | --- |
| `Upload Ref` | Destination Preservica folder reference. |
| `Upload type` | Operation for this row; values are case-sensitive. |
| `FullName` | Local file or directory path. Also used to derive a title when `Title` is blank. |
| `Title`, `Description`, `Security` | Optional entity or package metadata. |
| `Identifier`, `Identifier:<key>`, `Archive_Reference`, `Accession_Reference` | Optional identifiers. |
| `Retention Policy` | Optional retention policy name. |

For example:

```csv
Upload Ref,Upload type,FullName,Title
00000000-0000-0000-0000-000000000000,IO-Upload,/path/to/file.pdf,Example file
```

Replace the reference and path with real values. For new IO and SO upload
packages, omitting `Security` leaves pyPreservica's `open` default in effect.
Existing ZIP packages are uploaded unchanged. Set security explicitly when
that default is not appropriate.

### Upload types

| Value | Action |
| --- | --- |
| `SO-Create` | Create a structural object (folder). |
| `PA-Create` | Create a physical asset. |
| `IO-Upload` | Package and upload a local file, or upload an existing `.zip` package. |
| `SO-Upload` | Package the files in a local directory as a complex asset and upload it. |
| `SO-Crawl` | Use pyPreservica's filesystem crawler to upload a directory. |
| `SO-Crawl-Alt` | Use the alternative directory crawl. |
| `PAX-Create` | Create a PAX package locally. |
| `IO-PAX-Upload` | Create and upload a PAX package, or upload an existing `.zip` package. |

PAX workflows also use `PAX Path`, `Preservation` and `Access` columns; test
them with representative data before a production run. Unrecognized upload
types are logged and skipped.

A blank `Upload Ref` or `Use Parent` uses the most recently created `SO-Create`
reference; the first such row needs an earlier successfully created SO.
`--check-parents` verifies the destination folder; `--use-parent-of-asset`
allows an asset reference to resolve to its parent folder.

## XML metadata and configuration

Use `-m exact` or `-m flat` and point `-mdir` at a directory of XML templates:

```bash
preservica_upload /path/to/uploads.xlsx -u user -s server \
  -mdir /path/to/metadata -m exact
```

`exact` matches spreadsheet columns by XML path; `flat` matches by element
name. `-m` without a value selects `exact`. Without `-m`, XML metadata
generation is disabled. Local and remote template print/convert options are
available in `--help`; the parser still requires an input argument for these
utility modes.

Column names can be configured through `-opt /path/to/options.properties`
using an `[upload options]` section. A sample is provided in
[`upload options.properties`](preservica_modify/options/upload%20options.properties).
The CLI's default options-file path points to the modify options file; pass an
upload options file explicitly to use its settings.

## Progress and resuming

Interactive runs show row progress; direct package uploads also show bytes
transferred, not subsequent Preservica ingest. SO-Crawl shows row progress and
logs only. Progress bars are hidden when stderr is not a terminal.
`--log-file PATH` writes logs to a file as well as the terminal.

The upload checkpoint is `<input_file>_upload_continue.json`. Rows are marked
in progress before processing and complete afterward. If a row fails or is
interrupted, inspect Preservica before resuming: the server-side outcome may
be unknown. Once resolved, set `in_progress` to `false` and `position` to the
zero-based position of the next row; set `last_ref` to the most recently
created SO reference, or `null` if there is none. Keep the input and dummy
mode unchanged.

Input hashing detects file changes by default. `--no-checkpoint-hash` disables
that check; a checkpoint saved without a hash must be resumed with hashing
disabled. Legacy `<input_file>_continue.txt` tokens must be manually resolved
after checking previous progress.
