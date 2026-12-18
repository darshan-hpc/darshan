# XRDCL module tests

End-to-end tests for the Darshan XRDCL module, which records I/O done through
`XrdCl::File` (the XRootD client library). See `xrootd-module-plan.md` at the
top of the repository for the design.

## Build and run

1. Build and install Darshan with the module enabled (the module is off by
   default):

   ```sh
   ./prepare.sh
   mkdir build-xrdcl && cd build-xrdcl
   ../configure --prefix=$PWD/install --with-log-path-by-env=DARSHAN_LOGPATH \
       --with-jobid-env=NONE --enable-xrdcl-mod \
       --with-xrootd=$(spack location -i xrootd) CC=gcc CXX=g++
   make -j && make install
   ```

2. Start an XRootD server (from `xrootd-sandbox`):

   ```sh
   xrootd -c hello/conf/xrootd.cfg -l hello/logs/xrootd.log -b   # localhost:11094
   ```

3. Build the test clients and run the suite:

   ```sh
   cd darshan-test/xrdcl
   make
   ./run-tests.sh
   ```

   Environment overrides: `DARSHAN_INSTALL`, `XROOTD_PREFIX`, `URL_BASE`,
   `MONITOR_LIB` (see the top of `run-tests.sh`). The suite writes the
   server-side files `client_test.dat` and `up.dat`.

| file | what |
|---|---|
| `check-symbols.sh` | every `XrdCl::File` symbol in `libdarshan.so` exists in `libXrdCl.so` (run it first after an XRootD upgrade) |
| `simple_client.cc` | write 1 MiB, stat, read, vector read |
| `async_client.cc` | 8 async reads; `--exit-early` exits with reads in flight |
| `run-tests.sh` | runs everything below and checks counters with `darshan-parser` |
| `sample-output.txt` | `darshan-parser` counters from the runs in plan sections 6.3, 6.4 and 6.6 |

## Result

Last run: XRootD 6.1.0, GCC 15.2, non-MPI build, one local server:
**96 checks passed, 0 failed.** This covers the plan's 6.1 to 6.8, including the
optional monitoring-hook cross-check (6.7), plus the DXT tracing checks in 6.9.

The counters from `simple_client` match the table in the plan exactly, for both
`root://` and `file://`. Full counters are in `sample-output.txt`.

## DXT tracing (section 6.9)

The `DXT_XRDCL` module records one trace segment per successful read or
write, using the same on-disk format as `DXT_POSIX`/`DXT_MPIIO`. View it with
`darshan-dxt-parser` or pydarshan (`report.records['DXT_XRDCL']`). It is off
by default. Enable it with `DXT_ENABLE_IO_TRACE=1` (which turns on all DXT
modules) or with `DARSHAN_MOD_ENABLE=DXT_XRDCL`.

Section 6.9 checks:

- **Off by default:** the plain 6.3 run produces no `DXT_XRDCL` data.
- **`simple_client`:** 16 write segments (1 MiB in total) and 6 read
  segments (8412 bytes in total). The 6 reads are the single `Read` plus one
  segment for each of the 5 `VectorRead` chunks. All segments come from 1
  thread.
- **`async_client`:** 8 read segments (32 KiB in total), all from 1 thread.
  The completions run on XrdCl worker threads, but each segment records the
  thread that issued the operation.
- **`darshan-parser`:** still prints the counters and skips the trace module.
- **`darshan-convert`:** keeps all 22 segments.

Design choices to review:

1. **Vector operations become one segment per chunk.** All chunks of a call
   share the call's start and end time. This matches the per-chunk
   histogram/byte accounting of the counters. The catch is that
   `darshan-dxt-parser` output shows more segments than there were calls.
   The alternative is one segment per call, but a vector op has no single
   offset to record.
2. **Thread ID is the issuer's.** The wrappers capture `pthread_self()` when
   an async operation is issued and pass it through the C API (new `tid`
   argument on `darshan_xrdcl_record_rw`/`_vector`).
3. **Segment order follows completion order** for async operations, the same
   as the counters. Each segment's start time is when the operation was
   issued, so sorting by start time recovers issue order.
4. **Only successful reads and writes are traced.** Failures, metadata
   operations and open/close are not.
5. **DXT triggers don't apply.** `DXT_SMALL_IO_TRIGGER` and
   `DXT_UNALIGNED_IO_TRIGGER` filter only POSIX/MPI-IO traces.
6. **Only the module tables were updated in pydarshan.** The summary
   report's DXT heat maps and the experimental DXT plots still only know
   about `DXT_POSIX`/`DXT_MPIIO`.

## Observations

- **`file://` against POSIX.** The XRDCL and POSIX records for the same file
  agree on opens, bytes, write count, size histogram, max byte and
  sequential/consecutive counters. The one difference is reads: POSIX shows 6,
  XRDCL shows 1 `Read` plus 1 `VectorRead` of 5 chunks. XrdCl's local-file code
  turns the vector read into 5 `pread`s, so our per-chunk accounting
  (`VECTOR_READ_SEGS`) matches POSIX read for read: 1 + 5 = 6.
- **`xrdcp` record names.** The remote side is named like
  `root://localhost:11094//client_test.dat`, but the local side is
  `file://localhost/tmp/xrdcl-dl.dat` (with a `localhost` authority), not the
  `file:///tmp/...` form an application using `File::Open` directly would give.
  Matching an XRDCL record to its POSIX record by name needs to handle both.
- **`xrdcp` download:** one `PgRead` (1 MiB) remote, one `Write` locally.
  **Upload:** one local `Read`, one `PgWrite` (counted in both `WRITES` and
  `PGWRITES`).
- **Sync calls do go through the async overloads**, for every operation that
  `simple_client` exercises (Open, Close, Stat, Read, Write, VectorRead):
  `DARSHAN_XRDCL_DEBUG=1` shows each sync call followed by an async call at
  `depth=1`. Without the depth guard these would be double counted.
- **`--exit-early`:** 10 consecutive runs all exited 0 and wrote a log. That is
  a smoke test, not a stress test.

## Deviations from the plan

1. **Completion handler overrides both entry points.** The plan's skeleton only
   overrode `ResponseHandler::HandleResponseWithHosts`. That hangs `xrdcp`
   uploads: the `PgWrite` completion arrives through plain `HandleResponse`,
   the base-class no-op swallows it, and `xrdcp` waits forever in
   `XRootDDestination::Flush()`. `DarshanHandler` now overrides both and
   forwards to the same entry point on the caller's handler.
2. **26 `XrdCl::File` symbols, not 24.** The plan's table lists 13 operations
   (it said 12), each with a sync and an async overload.
3. **Debug tracing.** `DARSHAN_XRDCL_DEBUG=1` prints one line per intercepted
   call (with nesting depth) and one per async completion (which entry point
   delivered it, and whether it succeeded), plus the status when the real
   async call fails up front.
4. **Test harness details.** `run_darshan` applies `LD_PRELOAD` through `env` so
   it reaches only the client: if `timeout` is preloaded it writes its own,
   newer Darshan log and the suite parses the wrong one. The `file://` run
   writes to `/tmp/xrdcl-test.dat`.
5. **No separate C API unit test.** The plan mentions writing one in section
   6.1; the C API is exercised through the wrappers by every test above and
   there is no standalone test for it.

## Not tested / open issues

- Only a non-MPI build was tested. An MPI build should work (no reduction
  function is registered, so every rank writes its own records) but hasn't
  been run.
- Sync overloads that `simple_client` doesn't call (`PgRead`, `PgWrite`,
  `ReadV`, `WriteV`, `Sync`, `Truncate`, `VectorWrite`) and the failure paths
  (`ERRORS`) are compiled and symbol-checked but not exercised.
- Async reads record the requested size, not the bytes returned. This is
  untested near EOF, where the two differ.
- Exit with operations in flight is only smoke tested (10 runs). `fork`, the
  HTTP plugin and redirects are out of scope and untested.
- A default build (without `--enable-xrdcl-mod`) was checked to have no
  libstdc++ dependency and no XrdCl or `darshan_xrdcl` symbols, but its tests
  were not run.
