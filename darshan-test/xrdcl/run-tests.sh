#!/bin/bash
# End-to-end tests for the Darshan XRDCL module.
#
# Needs a running XRootD server (see README.md) and a Darshan build configured
# with --enable-xrdcl-mod and installed.
#
# usage: run-tests.sh
# environment (all optional):
#   DARSHAN_INSTALL  install prefix of the XRDCL-enabled Darshan build
#                    (default: ../../build-xrdcl/install)
#   XROOTD_PREFIX    XRootD install prefix (default: spack location -i xrootd)
#   URL_BASE         server URL (default: root://localhost:11094/)
#   MONITOR_LIB      libmonitor_plugin.so for the optional cross-check (6.7)
#   REDIR_URL_BASE   a redirector that sends opens of URL_BASE's files to
#                    another server, for the optional redirect test (6.11);
#                    e.g. xrootd-sandbox/server/conf/xrootd-redir.cfg
set -u

HERE=$(cd "$(dirname "$0")" && pwd)
DARSHAN_INSTALL=${DARSHAN_INSTALL:-$HERE/../../build-xrdcl/install}
XROOTD_PREFIX=${XROOTD_PREFIX:-$(spack location -i xrootd)}
URL_BASE=${URL_BASE:-root://localhost:11094/}
MONITOR_LIB=${MONITOR_LIB:-$HERE/../../../xrootd-sandbox/shims/libmonitor_plugin.so}

LIB=$DARSHAN_INSTALL/lib/libdarshan.so
PARSER=$DARSHAN_INSTALL/bin/darshan-parser
export LD_LIBRARY_PATH=$XROOTD_PREFIX/lib:$DARSHAN_INSTALL/lib:${LD_LIBRARY_PATH:-}
export PATH=$XROOTD_PREFIX/bin:$PATH

URL="${URL_BASE}/client_test.dat"     # root://host:port//client_test.dat

WORK=$(mktemp -d /tmp/xrdcl-tests.XXXXXX)
trap 'rm -rf "$WORK"' EXIT

PASS=0
FAIL=0
ok()   { echo "  ok    $*"; PASS=$((PASS+1)); }
bad()  { echo "  FAIL  $*"; FAIL=$((FAIL+1)); }
info() { echo "  info  $*"; }
section() { echo; echo "== $*"; }

[ -f "$LIB" ]    || { echo "missing $LIB (build with --enable-xrdcl-mod and make install)"; exit 2; }
[ -x "$PARSER" ] || { echo "missing $PARSER"; exit 2; }
for t in simple_client async_client; do
    [ -x "$HERE/$t" ] || { echo "missing $HERE/$t (run make)"; exit 2; }
done

# run_darshan <logdir> cmd...   run cmd under Darshan, logs go to <logdir>
run_darshan() {
    local d=$1; shift
    rm -rf "$d"; mkdir -p "$d"
    # The timeout keeps a hung client from wedging the whole suite. LD_PRELOAD
    # is set by env so that it applies to the command only: if timeout itself
    # were preloaded it would write its own (newer) Darshan log.
    timeout 60 env DARSHAN_LOGPATH="$d" DARSHAN_ENABLE_NONMPI=1 LD_PRELOAD="$LIB" "$@"
}

# parse_log <logdir> > file   darshan-parser output of the newest log
parse_log() {
    local l
    l=$(ls -t "$1"/*.darshan 2>/dev/null | head -1)
    [ -n "$l" ] || return 1
    "$PARSER" "$l"
}

# ctr <parsed> <module> <record name> <counter>   -> value
ctr() {
    awk -F'\t' -v m="$2" -v n="$3" -v c="$4" \
        '$1==m && $6==n && $4==c {print $5; exit}' "$1"
}

# names <parsed> <module> [pattern]   -> record names of that module
names() {
    awk -F'\t' -v m="$2" -v p="${3:-.}" '$1==m && $6 ~ p {print $6}' "$1" | sort -u
}

expect_eq() {   # parsed module name counter expected
    local v; v=$(ctr "$1" "$2" "$3" "$4")
    if [ "$v" = "$5" ]; then ok "$4 = $5"; else bad "$4 = ${v:-<missing>}, expected $5"; fi
}
expect_ge() {   # parsed module name counter minimum
    local v; v=$(ctr "$1" "$2" "$3" "$4")
    if [ -n "$v" ] && awk -v v="$v" -v m="$5" 'BEGIN{exit !(v+0 >= m+0)}'; then
        ok "$4 = $v (>= $5)"
    else bad "$4 = ${v:-<missing>}, expected >= $5"; fi
}
expect_gt0() {  # parsed module name counter
    local v; v=$(ctr "$1" "$2" "$3" "$4")
    if [ -n "$v" ] && awk -v v="$v" 'BEGIN{exit !(v+0 > 0)}'; then
        ok "$4 = $v (> 0)"
    else bad "$4 = ${v:-<missing>}, expected > 0"; fi
}

# The counters simple_client must produce for one XRDCL record (sections 6.3, 6.4)
check_simple_client() {   # parsed name
    local p=$1 n=$2
    expect_eq  "$p" XRDCL "$n" XRDCL_OPENS 2
    expect_eq  "$p" XRDCL "$n" XRDCL_WRITES 16
    expect_eq  "$p" XRDCL "$n" XRDCL_BYTES_WRITTEN 1048576
    expect_eq  "$p" XRDCL "$n" XRDCL_SIZE_WRITE_10K_100K 16
    expect_eq  "$p" XRDCL "$n" XRDCL_MAX_BYTE_WRITTEN 1048575
    expect_eq  "$p" XRDCL "$n" XRDCL_SEQ_WRITES 15
    expect_eq  "$p" XRDCL "$n" XRDCL_CONSEC_WRITES 15
    expect_eq  "$p" XRDCL "$n" XRDCL_STATS 1
    expect_eq  "$p" XRDCL "$n" XRDCL_READS 1
    expect_eq  "$p" XRDCL "$n" XRDCL_VECTOR_READS 1
    expect_eq  "$p" XRDCL "$n" XRDCL_VECTOR_READ_SEGS 5
    expect_eq  "$p" XRDCL "$n" XRDCL_VECTOR_READ_BYTES 8156
    expect_eq  "$p" XRDCL "$n" XRDCL_BYTES_READ 8412
    expect_eq  "$p" XRDCL "$n" XRDCL_REDIRECTED_OPENS 0
    expect_eq  "$p" XRDCL "$n" XRDCL_SERVER_CHANGES 0
    expect_eq  "$p" XRDCL "$n" XRDCL_SIZE_READ_100_1K 4
    expect_eq  "$p" XRDCL "$n" XRDCL_SIZE_READ_1K_10K 2
    expect_eq  "$p" XRDCL "$n" XRDCL_MAX_BYTE_READ 1048499
    expect_eq  "$p" XRDCL "$n" XRDCL_SEQ_READS 4
    expect_eq  "$p" XRDCL "$n" XRDCL_CONSEC_READS 0
    expect_eq  "$p" XRDCL "$n" XRDCL_ERRORS 0
    expect_eq  "$p" XRDCL "$n" XRDCL_ASYNC_OPS 0
    expect_gt0 "$p" XRDCL "$n" XRDCL_F_READ_TIME
    expect_gt0 "$p" XRDCL "$n" XRDCL_F_WRITE_TIME
    expect_gt0 "$p" XRDCL "$n" XRDCL_F_META_TIME
    local k a b
    for k in OPEN READ WRITE CLOSE; do
        a=$(ctr "$p" XRDCL "$n" XRDCL_F_${k}_START_TIMESTAMP)
        b=$(ctr "$p" XRDCL "$n" XRDCL_F_${k}_END_TIMESTAMP)
        if awk -v a="${a:-0}" -v b="${b:-0}" 'BEGIN{exit !(a>0 && b>=a)}'; then
            ok "$k timestamps: 0 < $a <= $b"
        else bad "$k timestamps: start=${a:-<missing>} end=${b:-<missing>}"; fi
    done
}

# ---------------------------------------------------------------------------
section "6.1 symbols exported by libdarshan.so exist in libXrdCl.so"
if "$HERE/check-symbols.sh" "$LIB" "$XROOTD_PREFIX/lib/libXrdCl.so"; then
    ok "check-symbols.sh"
else bad "check-symbols.sh"; fi

# ---------------------------------------------------------------------------
section "6.2 programs that don't use XRootD are unaffected"
echo hello > "$WORK/hello.txt"
if run_darshan "$WORK/log-plain" cat "$WORK/hello.txt" > "$WORK/cat.out" && grep -q hello "$WORK/cat.out"; then
    ok "cat ran normally under LD_PRELOAD"
else bad "cat failed under LD_PRELOAD"; fi
if parse_log "$WORK/log-plain" > "$WORK/plain.parsed"; then
    ok "a log was produced"
    if grep -q '^XRDCL' "$WORK/plain.parsed"; then bad "log has XRDCL records"; else ok "no XRDCL records"; fi
else bad "no log produced"; fi

# ---------------------------------------------------------------------------
section "6.3 simple_client against $URL"
if run_darshan "$WORK/log-root" "$HERE/simple_client" "$URL" > "$WORK/root.out" 2>&1; then
    ok "simple_client exited 0 ($(grep verify "$WORK/root.out"))"
else bad "simple_client failed:"; cat "$WORK/root.out"; fi
parse_log "$WORK/log-root" > "$WORK/root.parsed" || bad "no log"
RNAME=$(names "$WORK/root.parsed" XRDCL)
info "XRDCL record name(s): $RNAME"
if [ "$RNAME" = "root://localhost:11094//client_test.dat" ] || [ "$RNAME" = "$URL" ]; then
    ok "record name is the plain URL"
else bad "unexpected record name"; fi
if grep -q 'requuid\|?' <<< "$RNAME"; then bad "record name has a query string"; fi
check_simple_client "$WORK/root.parsed" "$RNAME"

# ---------------------------------------------------------------------------
section "6.4 simple_client against file://"
FILE_PATH=/tmp/xrdcl-test.dat
rm -f "$FILE_PATH"
if run_darshan "$WORK/log-file" "$HERE/simple_client" "file://$FILE_PATH" > "$WORK/file.out" 2>&1; then
    ok "simple_client exited 0 on file://"
else bad "simple_client failed on file://:"; cat "$WORK/file.out"; fi
parse_log "$WORK/log-file" > "$WORK/file.parsed" || bad "no log"
FNAME=$(names "$WORK/file.parsed" XRDCL)
info "XRDCL record name(s): $FNAME"
if [ -n "$FNAME" ]; then
    check_simple_client "$WORK/file.parsed" "$(head -1 <<< "$FNAME")"
else bad "no XRDCL record for file://"; fi
info "POSIX record for the same file (compare with XRDCL above):"
for c in POSIX_OPENS POSIX_READS POSIX_WRITES POSIX_BYTES_READ POSIX_BYTES_WRITTEN \
         POSIX_SIZE_WRITE_10K_100K POSIX_MAX_BYTE_WRITTEN; do
    info "  $c = $(ctr "$WORK/file.parsed" POSIX "$FILE_PATH" $c)"
done
X=$(head -1 <<< "$FNAME")
xw=$(ctr "$WORK/file.parsed" XRDCL "$X" XRDCL_BYTES_WRITTEN)
pw=$(ctr "$WORK/file.parsed" POSIX "$FILE_PATH" POSIX_BYTES_WRITTEN)
if [ -n "$xw" ] && [ "$xw" = "$pw" ]; then ok "XRDCL and POSIX bytes written agree ($xw)"
else bad "bytes written: XRDCL=${xw:-<missing>} POSIX=${pw:-<missing>}"; fi
xw=$(ctr "$WORK/file.parsed" XRDCL "$X" XRDCL_WRITES)
pw=$(ctr "$WORK/file.parsed" POSIX "$FILE_PATH" POSIX_WRITES)
if [ -n "$xw" ] && [ "$xw" = "$pw" ]; then ok "XRDCL and POSIX write counts agree ($xw)"
else bad "write counts: XRDCL=${xw:-<missing>} POSIX=${pw:-<missing>}"; fi
rm -f "$FILE_PATH"

# ---------------------------------------------------------------------------
section "6.5 async reads"
if run_darshan "$WORK/log-async" "$HERE/async_client" "$URL" > "$WORK/async.out" 2>&1; then
    ok "async_client: $(cat "$WORK/async.out")"
else bad "async_client failed:"; cat "$WORK/async.out"; fi
parse_log "$WORK/log-async" > "$WORK/async.parsed" || bad "no log"
A=$(names "$WORK/async.parsed" XRDCL | head -1)
expect_eq  "$WORK/async.parsed" XRDCL "$A" XRDCL_READS 8
expect_eq  "$WORK/async.parsed" XRDCL "$A" XRDCL_ASYNC_OPS 8
expect_eq  "$WORK/async.parsed" XRDCL "$A" XRDCL_BYTES_READ 32768
expect_eq  "$WORK/async.parsed" XRDCL "$A" XRDCL_SIZE_READ_1K_10K 8
expect_eq  "$WORK/async.parsed" XRDCL "$A" XRDCL_ERRORS 0
expect_gt0 "$WORK/async.parsed" XRDCL "$A" XRDCL_F_READ_TIME

info "exit-early (reads in flight at exit), 10 runs"
early_bad=0
for i in $(seq 1 10); do
    run_darshan "$WORK/log-early" "$HERE/async_client" "$URL" --exit-early > "$WORK/early.out" 2>&1
    rc=$?
    if [ $rc -ne 0 ]; then early_bad=1; echo "      run $i: exit status $rc"; cat "$WORK/early.out"; fi
    if ! ls "$WORK"/log-early/*.darshan > /dev/null 2>&1; then early_bad=1; echo "      run $i: no log written"; fi
done
if [ $early_bad -eq 0 ]; then ok "10/10 exit-early runs exited 0 and wrote a log"
else bad "exit-early runs had failures (see above)"; fi

# ---------------------------------------------------------------------------
section "6.6 xrdcp"
rm -f /tmp/xrdcl-dl.dat
if run_darshan "$WORK/log-dl" xrdcp -f "$URL" /tmp/xrdcl-dl.dat > "$WORK/dl.out" 2>&1; then
    ok "xrdcp download"
else bad "xrdcp download failed:"; cat "$WORK/dl.out"; fi
parse_log "$WORK/log-dl" > "$WORK/dl.parsed" || bad "no log"
info "XRDCL records: $(names "$WORK/dl.parsed" XRDCL | tr '\n' ' ')"
R=$(names "$WORK/dl.parsed" XRDCL '^root://' | head -1)
L=$(names "$WORK/dl.parsed" XRDCL 'xrdcl-dl.dat' | head -1)
expect_ge "$WORK/dl.parsed" XRDCL "$R" XRDCL_PGREADS 1
expect_eq "$WORK/dl.parsed" XRDCL "$R" XRDCL_BYTES_READ 1048576
if [ -n "$L" ]; then expect_eq "$WORK/dl.parsed" XRDCL "$L" XRDCL_BYTES_WRITTEN 1048576
else bad "no XRDCL record for the local destination file"; fi
expect_eq "$WORK/dl.parsed" POSIX /tmp/xrdcl-dl.dat POSIX_BYTES_WRITTEN 1048576

if run_darshan "$WORK/log-ul" xrdcp -f /tmp/xrdcl-dl.dat "${URL_BASE}/up.dat" > "$WORK/ul.out" 2>&1; then
    ok "xrdcp upload"
else bad "xrdcp upload failed:"; cat "$WORK/ul.out"; fi
parse_log "$WORK/log-ul" > "$WORK/ul.parsed" || bad "no log"
info "XRDCL records: $(names "$WORK/ul.parsed" XRDCL | tr '\n' ' ')"
U=$(names "$WORK/ul.parsed" XRDCL '^root://' | head -1)
w=$(ctr "$WORK/ul.parsed" XRDCL "$U" XRDCL_WRITES)
pw=$(ctr "$WORK/ul.parsed" XRDCL "$U" XRDCL_PGWRITES)
info "upload: WRITES=$w PGWRITES=$pw"
if [ "${w:-0}" -ge 1 ] 2>/dev/null; then ok "upload WRITES >= 1"; else bad "upload WRITES=${w:-<missing>}"; fi
expect_eq "$WORK/ul.parsed" XRDCL "$U" XRDCL_BYTES_WRITTEN 1048576
rm -f /tmp/xrdcl-dl.dat

# ---------------------------------------------------------------------------
section "6.7 cross-check against the XrdCl monitoring hook (optional)"
if [ -f "$MONITOR_LIB" ]; then
    XRD_CLIENTMONITOR=$(readlink -f "$MONITOR_LIB") run_darshan "$WORK/log-mon" \
        "$HERE/simple_client" "$URL" > "$WORK/mon.out" 2>&1
    parse_log "$WORK/log-mon" > "$WORK/mon.parsed" || bad "no log"
    M=$(names "$WORK/mon.parsed" XRDCL | head -1)
    # sum the monitor's per-open close events
    read -r mr mv ms mw < <(grep '^\[mon\] Close' "$WORK/mon.out" | sed -E \
        's/.*read=([0-9]+) \([0-9]+ B\) readv=([0-9]+) \(([0-9]+) segs.*write=([0-9]+).*/\1 \2 \3 \4/' |
        awk '{r+=$1; v+=$2; s+=$3; w+=$4} END{print r, v, s, w}')
    info "monitor totals over both opens: read=$mr readv=$mv segs=$ms write=$mw"
    expect_eq "$WORK/mon.parsed" XRDCL "$M" XRDCL_READS "${mr:--1}"
    expect_eq "$WORK/mon.parsed" XRDCL "$M" XRDCL_VECTOR_READS "${mv:--1}"
    expect_eq "$WORK/mon.parsed" XRDCL "$M" XRDCL_VECTOR_READ_SEGS "${ms:--1}"
    expect_eq "$WORK/mon.parsed" XRDCL "$M" XRDCL_WRITES "${mw:--1}"
else
    info "skipped: $MONITOR_LIB not found (set MONITOR_LIB, or run make in xrootd-sandbox/shims)"
fi

# ---------------------------------------------------------------------------
section "6.8 MOD_DISABLE XRDCL"
echo "MOD_DISABLE XRDCL" > "$WORK/darshan.cfg"
if DARSHAN_CONFIG_PATH=$WORK/darshan.cfg run_darshan "$WORK/log-dis" "$HERE/simple_client" "$URL" > "$WORK/dis.out" 2>&1; then
    ok "client still works with the module disabled"
else bad "client failed with the module disabled:"; cat "$WORK/dis.out"; fi
parse_log "$WORK/log-dis" > "$WORK/dis.parsed" || bad "no log"
if grep -q '^XRDCL' "$WORK/dis.parsed"; then bad "XRDCL records present although disabled"; else ok "no XRDCL records"; fi

# ---------------------------------------------------------------------------
section "6.9 DXT tracing (DXT_XRDCL module)"
DXTPARSER=$DARSHAN_INSTALL/bin/darshan-dxt-parser

# dxt_hdr <dxt-parsed> <field>   -> value of "# DXT, <field>: <value>"
dxt_hdr() { grep -o "$2: [0-9]*" "$1" | head -1 | awk '{print $NF}'; }
# dxt_sum <dxt-parsed> write|read   -> total length of those segments
dxt_sum() { awk -v k="$2" '$1=="X_XRDCL" && $3==k {s+=$6} END{print s+0}' "$1"; }
dxt_expect() {  # label actual expected
    if [ "$2" = "$3" ]; then ok "$1 = $3"; else bad "$1 = ${2:-<missing>}, expected $3"; fi
}

# off by default: the plain 6.3 run must not have produced DXT_XRDCL data
if grep -q '^# DXT_XRDCL module' <("$PARSER" "$(ls -t "$WORK"/log-root/*.darshan | head -1)"); then
    bad "DXT_XRDCL data present without enabling DXT"
else ok "DXT_XRDCL is off by default"; fi

# sync client, enabled the legacy way
DXT_ENABLE_IO_TRACE=1 run_darshan "$WORK/log-dxt" "$HERE/simple_client" "$URL" > /dev/null 2>&1 \
    || bad "simple_client failed with DXT enabled"
L=$(ls -t "$WORK"/log-dxt/*.darshan 2>/dev/null | head -1)
"$DXTPARSER" "$L" | sed -n '/^# DXT_XRDCL module data/,$p' > "$WORK/dxt.parsed"
if grep -q "file_name: ${RNAME}\$" "$WORK/dxt.parsed"; then ok "trace record named $RNAME"
else bad "no DXT_XRDCL trace for $RNAME"; fi
dxt_expect "write_count"            "$(dxt_hdr "$WORK/dxt.parsed" write_count)" 16
dxt_expect "read_count (1 + 5 vector chunks)" "$(dxt_hdr "$WORK/dxt.parsed" read_count)" 6
dxt_expect "bytes in write segments" "$(dxt_sum "$WORK/dxt.parsed" write)" 1048576
dxt_expect "bytes in read segments"  "$(dxt_sum "$WORK/dxt.parsed" read)" 8412
dxt_expect "number of threads"       "$(dxt_hdr "$WORK/dxt.parsed" 'number of threads')" 1
# darshan-parser must still show the counters and skip the trace module
"$PARSER" "$L" > "$WORK/dxt-base.parsed"
expect_eq "$WORK/dxt-base.parsed" XRDCL "$RNAME" XRDCL_WRITES 16
if grep -q '^DXT_XRDCL' "$WORK/dxt-base.parsed"; then bad "darshan-parser printed DXT records"
else ok "darshan-parser skips DXT_XRDCL"; fi

# async client, enabled by module name. Completions run on XrdCl threads,
# but every segment must carry the (single) issuing thread's id.
DARSHAN_MOD_ENABLE=DXT_XRDCL run_darshan "$WORK/log-dxt-async" "$HERE/async_client" "$URL" \
    > /dev/null 2>&1 || bad "async_client failed with DXT enabled"
"$DXTPARSER" "$(ls -t "$WORK"/log-dxt-async/*.darshan | head -1)" |
    sed -n '/^# DXT_XRDCL module data/,$p' > "$WORK/dxt-async.parsed"
dxt_expect "async read_count"        "$(dxt_hdr "$WORK/dxt-async.parsed" read_count)" 8
dxt_expect "async bytes in read segments" "$(dxt_sum "$WORK/dxt-async.parsed" read)" 32768
dxt_expect "async number of threads (issuer only)" \
    "$(dxt_hdr "$WORK/dxt-async.parsed" 'number of threads')" 1

# the trace module must survive darshan-convert
"$DARSHAN_INSTALL/bin/darshan-convert" "$L" "$WORK/converted.darshan" > /dev/null 2>&1
if [ "$("$DXTPARSER" "$WORK/converted.darshan" | sed -n '/^# DXT_XRDCL module data/,$p' |
        grep -c '^ X_XRDCL')" = 22 ]; then ok "darshan-convert keeps all 22 segments"
else bad "darshan-convert lost DXT_XRDCL segments"; fi

# ---------------------------------------------------------------------------
section "6.10 MonInfo tag for server-side monitoring"
# The module hands XrdCl a MonInfo tag built from the log header, so the
# server's monitoring stream can be joined back to this log.
DARSHAN_XRDCL_DEBUG=1 run_darshan "$WORK/log-tag" "$HERE/simple_client" "$URL" \
    > "$WORK/tag.out" 2>&1 || bad "simple_client failed"
parse_log "$WORK/log-tag" > "$WORK/tag.parsed" || bad "no log"
JOBID=$(awk '/^# jobid:/ {print $3}' "$WORK/tag.parsed")
START=$(awk '/^# start_time:/ {print $3}' "$WORK/tag.parsed")
TAG=$(sed -n 's/^darshan-xrdcl: MonInfo=\([^ ]*\) (set)$/\1/p' "$WORK/tag.out")
# darshan:<jobid>:<rank>:<sec>.<nsec>, where <sec> is start_time or one less
if [[ "$TAG" =~ ^darshan:${JOBID}:0:([0-9]+)\.[0-9]{9}$ ]] &&
   [ $(( START - BASH_REMATCH[1] )) -ge 0 ] && [ $(( START - BASH_REMATCH[1] )) -le 1 ]; then
    ok "MonInfo tag $TAG matches the log header (jobid $JOBID, start $START)"
else bad "MonInfo tag '${TAG}' vs header jobid $JOBID start $START"; fi
XRD_MONINFO=mine DARSHAN_XRDCL_DEBUG=1 run_darshan "$WORK/log-tag2" "$HERE/simple_client" "$URL" \
    > "$WORK/tag2.out" 2>&1 || bad "simple_client failed"
if grep -q 'MonInfo already set to "mine"' "$WORK/tag2.out"; then
    ok "a user-set XRD_MONINFO is left alone"
else bad "user-set XRD_MONINFO was not respected"; fi
DARSHAN_XRDCL_MONINFO=0 DARSHAN_XRDCL_DEBUG=1 run_darshan "$WORK/log-tag3" "$HERE/simple_client" "$URL" \
    > "$WORK/tag3.out" 2>&1 || bad "simple_client failed"
if grep -q 'MonInfo' "$WORK/tag3.out"; then bad "DARSHAN_XRDCL_MONINFO=0 still set a tag"
else ok "DARSHAN_XRDCL_MONINFO=0 disables the tag"; fi

# ---------------------------------------------------------------------------
section "6.11 redirected opens (optional)"
if [ -n "${REDIR_URL_BASE:-}" ]; then
    # add a user name too: it must not appear in the record name
    RURL=$(sed 's#^\([a-z]*://\)#\1xrdcltest@#' <<< "${REDIR_URL_BASE}/client_test.dat")
    run_darshan "$WORK/log-redir" "$HERE/simple_client" "$RURL" > "$WORK/redir.out" 2>&1 \
        || bad "simple_client via redirector failed"
    parse_log "$WORK/log-redir" > "$WORK/redir.parsed" || bad "no log"
    DNAME=$(names "$WORK/redir.parsed" XRDCL)
    info "asked for $RURL, record name: $DNAME"
    if [ -n "$DNAME" ] && [ "$DNAME" != "$RURL" ] && ! grep -q '@' <<< "$DNAME"; then
        ok "record is named after the data server, without user info"
    else bad "unexpected record name for a redirected open"; fi
    expect_eq "$WORK/redir.parsed" XRDCL "$DNAME" XRDCL_OPENS 2
    expect_eq "$WORK/redir.parsed" XRDCL "$DNAME" XRDCL_REDIRECTED_OPENS 2
    expect_eq "$WORK/redir.parsed" XRDCL "$DNAME" XRDCL_BYTES_READ 8412
else
    info "skipped: set REDIR_URL_BASE to a redirector (see xrootd-sandbox/server/conf/xrootd-redir.cfg)"
fi

# ---------------------------------------------------------------------------
echo
echo "passed: $PASS   failed: $FAIL"
[ $FAIL -eq 0 ]
