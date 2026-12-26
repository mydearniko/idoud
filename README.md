# idoud CLI

Small command-line client for uploading to and downloading from idoud.

## Install

Linux, macOS and Android (Termux):

```bash
curl -fsSL https://idoud.cc/s | sh
```

This is a short redirect to this repository's canonical `install.sh`. Run the
same command again at any time to install the newest GitHub release, including
when the installed CLI is too old to update itself.

In Termux, run the installer in a regular Termux shell. It selects the native
Android build for your Termux architecture and installs it in `$PREFIX/bin`.
If `idoud -z` stalls at `preparing plan` with an older Linux build, rerun the
installer once. After that, `idoud --update` selects Android releases. No root,
`proot`, or changes to DNS or certificate settings are needed.

Windows PowerShell:

```powershell
irm https://raw.githubusercontent.com/mydearniko/idoud/main/install.ps1 | iex
```

Build from source:

```bash
go build -trimpath -ldflags="-s -w" -o idoud .
```

`-trimpath` keeps your local build directory out of the executable; a plain
`go build` records absolute source paths in the binary. `-ldflags="-s -w"` drops
the symbol table and DWARF data. A local build reports `dev` as its version
unless you stamp one with `-X main.version=$(git describe --tags)`; the VCS
revision and commit time stay embedded as usual.

## Use

`--download-stdout-window SIZE` raises the bounded stdout range window for a
`--download -O -` transfer (default 512 MiB, allowed 2 MiB..1536 MiB). It sets
the memory bound for active plus pending ordered ranges; it does not change the
8 MiB plan body limit or write a payload to disk.

```bash
# Upload a file and print its public URL.
idoud archive.zip

# Stream a directory as an LZ4-compressed tar archive and upload it immediately.
# This names the upload after the selected path, for example project.tar.lz4.
idoud -z ./project

# Archive every shell-expanded path in one stream. Multiple paths default to
# archive.tar.lz4; use --name to choose another upload name.
idoud -z *

# Piped stdin is detected automatically, including its file extension.
cat archive.zip | idoud

# An extensionless override keeps your name and adds the detected suffix.
# For tar data compressed with LZ4, this uploads as backup.tar.lz4.
cat archive.tar.lz4 | idoud --name backup

# Protect an upload and limit downloads.
idoud archive.zip --password secret --download-limit 3

# Download by public URL or file ID.
idoud --download https://idoud.cc/AbC123/archive.zip
idoud --download AbC123 --download-output ./archive.zip

# Stream the verified payload to stdout (no part/checkpoint file is created).
# Output is raw bytes only; progress and errors go to stderr. A failure may
# leave a partial stdout stream because it cannot be rewound.
idoud --download AbC123 --download-output - > archive.zip

# Install the newest release for this operating system and CPU.
idoud --update
```

Run `idoud --help` for the compact command reference, `idoud --help-all` for
every advanced option, and standalone `idoud -v`, `idoud -V`, or
`idoud --version` for build identification. With a transfer input, `-v` retains
its existing `--verbose` meaning.

## Behavior

- The CLI asks the public API for an upload or download plan.
- Upload chunks are distributed across the plan's active node origins. Route
  health is shared by every worker, so one failed probe moves the transfer to
  another route—or directly to the plan's standby—without sending every chunk
  through the same failure first. The public server is only the final emergency
  relay, not the normal data path.
- Normal-file uploads keep a small local resume token. Re-running the same
  command reuses the existing upload and skips chunks already stored by the
  provider. Keep the file unchanged until the upload finishes. If the CLI
  detects a change, it stops without printing a link. On Linux, replacing
  the file or changing its metadata also resets automatic upload resume,
  even if the file size and modification time are unchanged. Older Linux
  resume tokens are not reused.
- Uploads start with one part at a time. The CLI measures how long full parts
  take to write and raises concurrency gradually. Fast writes also allow
  `-z` and stdin to read ahead before the first storage confirmation. The
  queue grows with the number of parts still awaiting confirmation, even
  with one writer. Stream memory and server limits still apply. Slow writes
  and retries reduce concurrency.
  `-p` sets the ceiling; `-b` sets a fixed writer limit instead of adapting.
  For a very unstable connection, try `idoud -b 1 -z .`.
- Downloads fetch independent byte ranges from the plan's mirrors and write
  directly to a persistent `.idoud.part` file. Re-running the command skips
  verified ranges and atomically promotes the file when complete. A changed,
  newly supplied or removed ETag forces a fresh download. Local file errors
  stop the transfer instead of triggering network retries.
  The plan must include an explicit, unambiguous file size, even for an
  empty file. If a mirror returns a different ETag from the plan or multiple
  ETags (including HTTP trailers), the CLI discards that response and tries
  another eligible mirror. A multipart response cannot replace a single range.
  If the last attempt saved no new ranges, automatic mode resumes with up to
  two requests so a slow connection can finish a range before another outage.
  Normal parallelism returns after the first saved range or two seconds,
  whichever comes first. An explicit `--parallel` skips this limit.
  A second download to the same destination stops before fetching any ranges
  while the first is writing. Leave its `.idoud.lock` file in place.
  The destination must be a regular file or a new path. If it changes during
  a transfer, the CLI stops before replacing it. Check your local edits before
  rerunning the command: a new invocation can replace the existing file.
  Use `-O` to choose another name for files ending in `.idoud.part`,
  `.idoud.part.json`, or `.idoud.lock`; these suffixes are reserved.
  `--download-output -` instead writes raw bytes in file order to stdout,
  with no payload files or checkpoint. It cannot be combined with `--output`,
  `--json`, or `--resume-timeout`. Progress and errors go to stderr. On failure
  stdout may already contain a prefix; check the command's exit status.
  On Linux, Ctrl+C also stops a write to a full pipe when the reader is idle.
- Transfers retry interruptions for 24 hours by default (`--resume-timeout`).
  Upload preparation stops immediately if the server certificate cannot be verified.
  Upload requests normally have two minutes, or 95 seconds for the final
  part. With one writer, continued progress can extend the default deadline
  by up to ten minutes. Each download range times out after two minutes
  without another 256 bytes or the end of the body. The total limit is
  two minutes plus the larger of ten minutes or six minutes per download
  worker (up to 200 workers). Older servers and proxies may time out sooner.
  `--request-timeout` and `--final-request-timeout` set fixed deadlines.
- Standard-input and `-z` uploads keep complete retryable chunks in RAM only.
  In automatic mode they start with up to four parts plus one for lookahead.
  As parts finish sending, the next ones can start while storage confirms
  earlier writes. The CLI keeps those parts for retries and waits for all
  confirmations before reporting success. Route and memory limits still
  apply: with 10 MiB parts, `-M 256MiB` allows up to 24 requests plus
  lookahead. Slow route probes can finish in the background.
  The automatic budget accounts for memory managed by Go, including a
  configured `GOMEMLIMIT`. When only two buffers fit, an unknown-length
  stream can read one byte ahead to use both while waiting for replies.
  `-M`/`--stream-memory` overrides the automatic buffer budget.
- Piped stdin is an automatic upload input, so `producer | idoud` needs no
  stdin flag or filename. When the name is automatic—or `-n`/`--name` is
  extensionless—the CLI incrementally inspects a replayable in-memory prefix,
  normally only 512 bytes, and appends the detected extension without changing
  or dropping stream bytes. Compound tar compression is recognized for Gzip,
  Bzip2, and LZ4 (for example `.tar.lz4`); unknown binary data safely falls
  back to `.bin`. Supplying an extension skips inspection entirely.
  For unknown-size input the first byte of the next part lets the CLI send
  the preceding part. It does not wait for two full parts. A stdin read error
  or a failure writing the archive stream stops the upload without a link.
  Redirected regular files start at the current input position, including
  for type detection. On Linux, an idle pipe does not block cancellation or
  keep the CLI waiting after a permanent upload error.
- `-z`/`--archive` accepts one or more paths and streams one standards-compatible
  `.tar.lz4` archive directly into the uploader without creating a temporary
  archive. This includes commands such as `idoud -z *`; Unix shells expand the
  operands before launch, while the CLI expands `*` and `?` on Windows when the
  native shell passes them through. Operands become top-level tar entries in
  argument order. A single operand names the upload after that path, while
  multiple operands default to `archive.tar.lz4`.
  Absolute source paths are never stored in the tar. Symlinks are preserved
  rather than followed. Duplicate top-level names receive a free suffix
  (`~2`, `~3`, ...). LZ4 compression runs concurrently across the available CPU
  capacity. The CLI reads files ahead in parallel, including files smaller
  than 64 KiB, and reuses their buffers in tar order. Larger files that do
  not fit a buffer stream directly. Read-ahead scales down with available
  memory and switches to sequential reads on very-low-memory systems.
- `-z` archives live trees on a best-effort basis, not as a filesystem snapshot.
  Missing, inaccessible or replaced inputs and sockets are skipped. A growing
  file is read up to its size at open; changes during the read can leave a mix
  of versions. If reading stops early, only the bytes read are stored when the
  header is still pending. Once a tar header has been sent, the missing tail
  must be filled with zeros to keep subsequent entries readable. Check stderr
  for counts and up to ten examples each of skipped, changed, partial and
  renamed entries. A successful upload means the archive was transferred, not
  that every file is intact. If no entry can be archived, the command fails.
- In stored entry names (top-level and nested), a literal `\` becomes `%5C`,
  and the sequences `%25`, `%5C`, `%5c` become `%2525`, `%255C`, `%255c`,
  so distinct names such as `a\b`,
  `a_b`, and `a%5Cb` extract as different files. Ordinary `%` is kept as-is
  (`100%` and `file%20ok` extract unchanged), as are `/` separators and `.`/`..`
  path segments. On Unix, relative symlink targets that stay inside the
  archived directory get the same character escaping applied to their text
  (without rewriting `/`, `./`, or `../`) so they resolve to the renamed
  entries after extraction; absolute targets and targets outside that
  directory are stored unchanged, and Windows symlink targets are unchanged.
- Diagnostics go to stderr. Successful machine-readable output stays isolated
  on stdout.
- Interactive terminals get a compact idoud-styled transfer display on stderr.
  One progressive heading gains the name, size, and route plan as they become
  available, then remains as the single summary above the progress bar.
  Uploads show smooth, retry-safe request-body progress as `sent` and separately
  show provider-confirmed `stored` bytes, so retry traffic is never double
  counted or mistaken for durability. Download progress counts bytes written to
  the resumable part file. Rates use rolling byte windows, known-size ETAs
  include slow stdin input, and finalization/file sync remain separate phases.
- Unknown-size stdin and `-z` streams show read/packed, sent, and confirmed
  stored bytes, rate, activity, and retries without inventing a percentage or ETA.
  Redirected stderr remains quiet in the default `auto` mode, `--no-progress`
  disables the display, and `NO_COLOR` preserves the layout without terminal
  colors.
- Windows Terminal v1.6+ automatically mirrors interactive transfer state into
  its tab progress ring and Windows taskbar through OSC 9;4, for both native
  Windows and WSL sessions. Planning, connection setup, and unknown-size
  streams are indeterminate; known uploads advance smoothly with sent bytes but
  reserve 100% for provider-confirmed storage; downloads use bytes written to
  disk; retry/stall states are warnings; failures report the error state; and
  every completion clears the terminal state. `IDOUD_TAB_PROGRESS=on` enables
  the protocol on another compatible interactive TTY when automatic Windows
  Terminal detection is unavailable, while `off` disables it. Redirected
  output, `--progress=plain`, and `--no-progress` never receive these terminal
  control sequences.
- `--progress=lines` (or `-g lines`) keeps the interactive spinner, progress
  bar, rate, ETA, part counts, and completion layout, but writes every refresh
  as a separate timestamped line without cursor-control sequences. Unchanged
  snapshots are collapsed to a one-second heartbeat. It remains enabled when
  stderr is redirected, and `IDOUD_PROGRESS=lines` selects it by default.
- `--non-interactive` (or `--progress=plain`) emits timestamped, ANSI-free,
  line-oriented progress to stderr even when redirected. It separately reports
  request-body bytes, fully written request bodies, provider-confirmed bytes,
  rolling and end-to-end rates, active requests, retries, confirmation latency,
  and ETA. `IDOUD_PROGRESS=plain` enables the same mode for services and scripts.
- Known random-access files start their final range inside the initial bounded
  concurrency window. This avoids a cold serial final request while preserving
  the server-advertised concurrency ceiling and durable-confirmation semantics.
- `idoud --update` (or `idoud -a`) discovers the latest release without using
  the rate-limited GitHub API, verifies the selected platform binary against the
  published SHA-256 checksums, runs its version check, and atomically replaces
  the current executable. The legacy positional `idoud update` remains
  available, but uploads a local regular file named `update` when one exists.
  Linux, macOS, and Windows release targets are supported.

## Automation

`--output url` is the default and prints one URL (upload) or output path
(download). `--output none` suppresses success output when only the exit status
matters. `--output json` or `--json` emits one schema-versioned JSON document
for success, help, and errors.

Capture a complete human- and AI-readable transfer log without disturbing the
URL or JSON written to stdout:

```sh
idoud -g lines archive.bin 2>idoud-pretty.log
idoud --non-interactive archive.bin 2>idoud-transfer.log
cat archive.bin | idoud --name archive.bin --progress=plain \
  2>idoud-transfer.log
```

Set `IDOUD_RANGE_RECEIPTS=1` to emit one machine-readable `receipt op=PUT`
or `receipt op=GET` line per upload chunk or download range attempt on stderr.
It is off by default; when enabled it suppresses only the automatic animated
progress display, while explicit `--progress=lines` or `--progress=plain`
output stays line-oriented, and stdout URLs, JSON, and payload bytes are
unchanged.

Stable JSON error codes are:

- `usage_error`
- `input_error`
- `upload_failed`
- `download_failed`

## Operator diagnostics

Run `idoud --help-all` (or `idoud -A`) to show transport tuning and
address-pinning controls. `IDOUD_SHOW_OPERATOR_FLAGS=1 idoud --help` remains a
compatibility alias. Advanced controls stay out of compact help because
server-provided plans are the production source of truth.

## Development

```bash
go test ./...
go vet ./...
```

Releases are built by GoReleaser from `.goreleaser.yml` with `-trimpath`,
`-s -w`, and the tag stamped into `main.version`. Each release publishes raw
per-platform binaries plus `checksums.txt`.
For Android builds, put the Android NDK's LLVM `bin` directory on `PATH`.
