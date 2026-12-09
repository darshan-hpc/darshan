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

Last run: XRootD 5.8.4, GCC 15.2, non-MPI build, one local server:
**83 checks passed, 0 failed.** This covers the plan's 6.1 to 6.8, including the
optional monitoring-hook cross-check (6.7).

The counters from `simple_client` match the table in the plan exactly, for both
`root://` and `file://`. Full counters are in `sample-output.txt`.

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
