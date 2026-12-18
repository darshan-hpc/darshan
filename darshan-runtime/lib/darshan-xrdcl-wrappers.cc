/*
 * Copyright (C) 2026 University of Chicago.
 * See COPYRIGHT notice in top-level directory.
 *
 */

/* Interposition layer for the XRDCL module.
 *
 * Each wrapper is written as a definition of the XrdCl::File member function
 * itself, so the compiler produces the exact mangled symbol (and handles the
 * hidden return pointer for XRootDStatus). The real implementation is found
 * with dlsym(RTLD_NEXT, <mangled name>) and called as a plain function whose
 * first argument is the File*. This relies on the Itanium C++ ABI (GCC and
 * Clang on Linux) and on the libstdc++ __cxx11 ABI that XRootD is built with.
 *
 * This file deliberately includes no Darshan runtime headers; all record
 * keeping happens behind the C API in darshan-xrdcl.h.
 */

#include <XrdCl/XrdClFile.hh>
#include <XrdCl/XrdClFileSystem.hh>
#include <XrdCl/XrdClEnv.hh>
#include <XrdCl/XrdClXRootDResponses.hh>
#include <dlfcn.h>
#include <pthread.h>
#include <sys/uio.h>
#include <cstdio>
#include <cstdlib>
#include <atomic>
#include <cstring>
#include <mutex>
#include <string>
#include <type_traits>
#include <typeinfo>
#include <utility>
#include <vector>

#include "darshan-xrdcl.h"

/* XRootD 6 changed the trailing timeout parameter of every XrdCl::File
 * method from uint16_t to time_t. Work out from the header which one we are
 * building against: a member pointer cast only compiles if Close(T) exists
 * with exactly that parameter type.
 */
template <class T, class = void>
struct xrdcl_close_takes : std::false_type {};
template <class T>
struct xrdcl_close_takes<T, std::void_t<decltype(
    static_cast<XrdCl::XRootDStatus (XrdCl::File::*)(T)>(&XrdCl::File::Close))>>
    : std::true_type {};

using xrdcl_timeout_t = std::conditional_t<xrdcl_close_takes<time_t>::value,
                                           time_t, uint16_t>;
static_assert(xrdcl_close_takes<xrdcl_timeout_t>::value,
              "XrdCl::File::Close takes neither time_t nor uint16_t");

namespace {

/* >0 while this thread is inside one of our sync wrappers. The real sync
 * implementations call the async overloads through the PLT; without this
 * guard every sync call would be recorded twice.
 */
thread_local int xrdcl_depth = 0;

struct DepthGuard
{
    DepthGuard() { ++xrdcl_depth; }
    ~DepthGuard() { --xrdcl_depth; }
};

/* DARSHAN_XRDCL_DEBUG=1 prints one line per intercepted call and per async
 * completion
 */
bool dbg_on()
{
    static const bool on = (getenv("DARSHAN_XRDCL_DEBUG") != nullptr);
    return on;
}

void dbg(const char *op, const char *kind)
{
    if(dbg_on())
        fprintf(stderr, "darshan-xrdcl: %s(%s) depth=%d\n", op, kind, xrdcl_depth);
}

template <class F> F resolve(const char *sym)
{
    void *p = dlsym(RTLD_NEXT, sym);
    if(!p)
        fprintf(stderr, "darshan: XRDCL module could not resolve %s\n", sym);
    return reinterpret_cast<F>(p);
}

/* XrdCl's "LastURL" property for an open File: the URL of the data server
 * it is talking to (after redirects), including the query string. Empty if
 * the File is not open. Safe to call from an open completion: XrdCl drops
 * the File's state lock before it calls the user's handler.
 */
std::string last_url(const void *fh)
{
    using get_prop_t = bool (*)(const XrdCl::File *, const std::string &,
                                std::string &);
    static auto get_prop = resolve<get_prop_t>(
        "_ZNK5XrdCl4File11GetPropertyERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEERS6_");
    std::string v;
    if(get_prop)
    {
        try { get_prop(static_cast<const XrdCl::File *>(fh), "LastURL", v); }
        catch(...) { v.clear(); }
    }
    return v;
}

/* Everything needed to report one operation to the C module. All data is
 * copied, because by the time an async completion runs the caller's
 * arguments may be gone.
 */
struct OpInfo
{
    enum Kind { OPEN, CLOSE, RW, VECTOR, META } kind;
    const void *fh;
    darshan_xrdcl_op op;
    uint64_t off, len;
    int is_write;
    std::string url;
    std::vector<uint64_t> offs;
    std::vector<uint32_t> lens;
    uint64_t tid = 0;   /* issuing thread for DXT; 0 = the recording thread */
};

void dispatch(const OpInfo &i, bool ok, int is_async, double t1, double t2)
{
    switch(i.kind)
    {
    case OpInfo::OPEN:
        darshan_xrdcl_record_open(i.fh, i.url.c_str(),
            ok ? last_url(i.fh).c_str() : nullptr, ok, is_async, t1, t2);
        break;
    case OpInfo::CLOSE:
        /* for a close, url holds LastURL as of when the close was issued */
        darshan_xrdcl_record_close(i.fh, i.url.c_str(), ok, is_async, t1, t2);
        break;
    case OpInfo::RW:
        darshan_xrdcl_record_rw(i.fh, i.op, i.off, i.len, ok, is_async, t1, t2, i.tid);
        break;
    case OpInfo::VECTOR:
        darshan_xrdcl_record_vector(i.fh, i.is_write, (int)i.offs.size(),
            i.offs.data(), i.lens.data(), ok, is_async, t1, t2, i.tid);
        break;
    case OpInfo::META:
        darshan_xrdcl_record_meta(i.fh, i.op, ok, is_async, t1, t2);
        break;
    }
}

OpInfo open_info(const void *fh, const std::string &url)
{
    OpInfo i{OpInfo::OPEN, fh, DARSHAN_XRDCL_OP_READ, 0, 0, 0, url, {}, {}};
    return i;
}
OpInfo close_info(const void *fh)
{
    return OpInfo{OpInfo::CLOSE, fh, DARSHAN_XRDCL_OP_READ, 0, 0, 0,
                  last_url(fh), {}, {}};
}
OpInfo rw_info(const void *fh, darshan_xrdcl_op op, uint64_t off, uint64_t len)
{
    return OpInfo{OpInfo::RW, fh, op, off, len, 0, {}, {}, {}};
}
OpInfo meta_info(const void *fh, darshan_xrdcl_op op)
{
    return OpInfo{OpInfo::META, fh, op, 0, 0, 0, {}, {}, {}};
}
OpInfo vector_info(const void *fh, int is_write, const XrdCl::ChunkList &c)
{
    OpInfo i{OpInfo::VECTOR, fh, DARSHAN_XRDCL_OP_READ, 0, 0, is_write, {}, {}, {}};
    i.offs.reserve(c.size());
    i.lens.reserve(c.size());
    for(const auto &x : c)
    {
        i.offs.push_back(x.offset);
        i.lens.push_back(x.length);
    }
    return i;
}

uint64_t iov_total(const struct iovec *iov, int cnt)
{
    uint64_t t = 0;
    for(int k = 0; k < cnt; k++)
        t += iov[k].iov_len;
    return t;
}

/* Wraps the caller's handler so completion is timed and recorded on
 * whichever XrdCl thread delivers it.
 */
struct DarshanHandler : XrdCl::ResponseHandler
{
    XrdCl::ResponseHandler *inner;
    OpInfo info;
    double t1;

    DarshanHandler(XrdCl::ResponseHandler *h, OpInfo &&i)
        : inner(h), info(std::move(i)), t1(darshan_xrdcl_wtime())
    {
        /* constructed on the issuing thread; completion runs elsewhere */
        info.tid = (uint64_t)pthread_self();
    }

    /* XrdCl delivers completions through either of these two entry points
     * (some code paths call HandleResponse directly), so both must record
     * the operation and forward to the same entry point on the caller's
     * handler. Forgetting one means the base-class no-op swallows the
     * completion and the caller waits forever.
     */
    void HandleResponseWithHosts(XrdCl::XRootDStatus *st, XrdCl::AnyObject *rsp,
        XrdCl::HostList *hosts) override
    {
        XrdCl::ResponseHandler *h = record_and_release(st, rsp, "WithHosts");
        if(h)
            h->HandleResponseWithHosts(st, rsp, hosts);
        else
        {
            delete st;
            delete rsp;
            delete hosts;
        }
    }

    void HandleResponse(XrdCl::XRootDStatus *st, XrdCl::AnyObject *rsp) override
    {
        XrdCl::ResponseHandler *h = record_and_release(st, rsp, "plain");
        if(h)
            h->HandleResponse(st, rsp);
        else
        {
            delete st;
            delete rsp;
        }
    }

private:
    /* Record the completed operation, then delete this handler. Returns the
     * caller's handler (may be null). Must be the last use of 'this'.
     */
    XrdCl::ResponseHandler *record_and_release(XrdCl::XRootDStatus *st,
        XrdCl::AnyObject *, const char *via)
    {
        double t2 = darshan_xrdcl_wtime();
        bool ok = (st && st->IsOK());
        if(dbg_on())
            fprintf(stderr, "darshan-xrdcl: async completion (%s) kind=%d ok=%d\n",
                via, (int)info.kind, (int)ok);
        try { dispatch(info, ok, 1, t1, t2); } catch(...) {}
        XrdCl::ResponseHandler *h = inner;
        delete this;
        return h;
    }
};

/* Run a sync call, timing it on the calling thread. 'record' is called as
 * record(ok, t1, t2) after the call returns.
 */
template <class Call, class Rec>
XrdCl::XRootDStatus run_sync(const char *name, Call call, Rec record)
{
    dbg(name, "sync");
    if(xrdcl_depth)
        return call();
    double t1 = darshan_xrdcl_wtime();
    XrdCl::XRootDStatus st;
    {
        DepthGuard g;
        st = call();
    }
    double t2 = darshan_xrdcl_wtime();
    try { record(st.IsOK(), t1, t2); } catch(...) {}
    return st;
}

/* Run an async call with our handler spliced in front of the caller's.
 * 'mk' builds the OpInfo (only when we are going to record), 'call' issues
 * the real call given the handler to pass.
 */
template <class MkInfo, class Call>
XrdCl::XRootDStatus run_async(const char *name, XrdCl::ResponseHandler *h,
    MkInfo mk, Call call)
{
    dbg(name, "async");
    if(xrdcl_depth)     /* called from inside one of our sync wrappers */
        return call(h);

    DarshanHandler *dh = nullptr;
    try { dh = new DarshanHandler(h, mk()); }
    catch(...) { delete dh; return call(h); }

    XrdCl::XRootDStatus st = call(dh);
    if(dbg_on() && !st.IsOK())
        fprintf(stderr, "darshan-xrdcl: %s(async) real call returned: %s\n",
            name, st.ToStr().c_str());
    if(!st.IsOK())
    {
        /* XrdCl will never call the handler, so record the failure here.
         * NOTE: we must not touch dh after a successful call: the completion
         * may already have run and deleted it.
         */
        try { dispatch(dh->info, false, 1, dh->t1, darshan_xrdcl_wtime()); }
        catch(...) {}
        dh->inner = nullptr;
        delete dh;
    }
    return st;
}

/* Tag this process's XRootD sessions so server-side monitoring can be tied
 * back to this Darshan log. XrdCl sends its "MonInfo" setting as xrd.info in
 * every login request, and the server copies it into the "&y=" field of the
 * user record in its UDP monitoring stream. The tag must therefore be in
 * place before the first login, whichever API triggers it, so this runs from
 * the File and FileSystem constructors (every XrdCl data or namespace
 * operation needs one of them) as well as from Open. Sessions logged in some
 * other way (e.g. a bare CopyProcess that never builds either) go untagged.
 *
 * A user-set XRD_MONINFO wins: XrdCl::Env::PutString refuses to override a
 * value imported from the environment. DARSHAN_XRDCL_MONINFO=0 turns this off.
 *
 * If Darshan or XrdCl is not initialized yet (objects built during static
 * initialization) nothing is marked done, so a later call tries again.
 *
 * Like the File methods, the Env calls go through dlsym so that libdarshan
 * takes no link-time dependency on libXrdCl.
 */
void set_moninfo_once()
{
    static std::atomic<bool> done{false};
    static std::mutex mu;
    if(done.load(std::memory_order_acquire))
        return;
    std::lock_guard<std::mutex> guard(mu);
    if(done.load(std::memory_order_relaxed))
        return;

    const char *e = getenv("DARSHAN_XRDCL_MONINFO");
    if(e && strcmp(e, "0") == 0)
    {
        done.store(true, std::memory_order_release);
        return;
    }
    char tag[300];
    if(darshan_xrdcl_moninfo_tag(tag, sizeof(tag)) != 0)
        return;     /* Darshan not ready (or module disabled): retry later */

    using get_env_t = XrdCl::Env *(*)();
    using get_str_t = bool (*)(XrdCl::Env *, const std::string &,
                               std::string &);
    using put_str_t = bool (*)(XrdCl::Env *, const std::string &,
                               const std::string &);
    static auto get_env = resolve<get_env_t>(
        "_ZN5XrdCl10DefaultEnv6GetEnvEv");
    static auto get_str = resolve<get_str_t>(
        "_ZN5XrdCl3Env9GetStringERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEERS6_");
    static auto put_str = resolve<put_str_t>(
        "_ZN5XrdCl3Env9PutStringERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEES8_");
    if(!get_env || !get_str || !put_str)
    {
        done.store(true, std::memory_order_release);   /* never will work */
        return;
    }
    XrdCl::Env *env = get_env();
    if(!env)
        return;     /* XrdCl not initialized yet: retry later */

    std::string cur;
    if(get_str(env, "MonInfo", cur) && !cur.empty())
    {
        if(dbg_on())
            fprintf(stderr, "darshan-xrdcl: MonInfo already set to "
                    "\"%s\", leaving it\n", cur.c_str());
    }
    else
    {
        bool ok = put_str(env, "MonInfo", tag);
        if(dbg_on())
            fprintf(stderr, "darshan-xrdcl: MonInfo=%s (%s)\n", tag,
                    ok ? "set" : "refused");
    }
    done.store(true, std::memory_order_release);
}

}  // namespace

/* Resolve the real function (once) and bail out with an error status if
 * it can't be found. The remaining arguments are the real function's
 * parameter types, including the leading File*.
 *
 * SYM is the mangled name minus the code for the trailing timeout
 * parameter; every wrapped method ends with one. The Itanium ABI code for a
 * builtin type is exactly its typeid name ("t" for uint16_t, "l" for time_t
 * on LP64), so append that.
 */
#define REAL(SYM, ...) \
    using fn_t = XrdCl::XRootDStatus (*)(__VA_ARGS__); \
    static fn_t real = resolve<fn_t>( \
        (std::string(SYM) + typeid(xrdcl_timeout_t).name()).c_str()); \
    if(!real) return XrdCl::XRootDStatus(XrdCl::stError, XrdCl::errInternal)

namespace XrdCl {

/* ---- Open ------------------------------------------------------------- */

XRootDStatus File::Open(const std::string &url, OpenFlags::Flags f,
    Access::Mode m, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File4OpenERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEENS_9OpenFlags5FlagsENS_6Access4ModeE",
        File *, const std::string &, OpenFlags::Flags, Access::Mode, xrdcl_timeout_t);
    set_moninfo_once();
    return run_sync("Open",
        [&] { return real(this, url, f, m, to); },
        [&](bool ok, double t1, double t2) {
            darshan_xrdcl_record_open(this, url.c_str(),
                ok ? last_url(this).c_str() : nullptr, ok, 0, t1, t2); });
}

XRootDStatus File::Open(const std::string &url, OpenFlags::Flags f,
    Access::Mode m, ResponseHandler *h, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File4OpenERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEENS_9OpenFlags5FlagsENS_6Access4ModeEPNS_15ResponseHandlerE",
        File *, const std::string &, OpenFlags::Flags, Access::Mode, ResponseHandler *, xrdcl_timeout_t);
    set_moninfo_once();
    return run_async("Open", h,
        [&] { return open_info(this, url); },
        [&](ResponseHandler *x) { return real(this, url, f, m, x, to); });
}

/* ---- Close ------------------------------------------------------------ */

XRootDStatus File::Close(xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File5CloseE", File *, xrdcl_timeout_t);
    /* the server may differ from open time if XrdCl recovered elsewhere */
    std::string cur = xrdcl_depth ? std::string() : last_url(this);
    return run_sync("Close",
        [&] { return real(this, to); },
        [&](bool ok, double t1, double t2) {
            darshan_xrdcl_record_close(this, cur.c_str(), ok, 0, t1, t2); });
}

XRootDStatus File::Close(ResponseHandler *h, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File5CloseEPNS_15ResponseHandlerE", File *, ResponseHandler *, xrdcl_timeout_t);
    return run_async("Close", h,
        [&] { return close_info(this); },
        [&](ResponseHandler *x) { return real(this, x, to); });
}

/* ---- Stat ------------------------------------------------------------- */

XRootDStatus File::Stat(bool force, StatInfo *&resp, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File4StatEbRPNS_8StatInfoE", File *, bool, StatInfo *&, xrdcl_timeout_t);
    return run_sync("Stat",
        [&] { return real(this, force, resp, to); },
        [&](bool ok, double t1, double t2) {
            darshan_xrdcl_record_meta(this, DARSHAN_XRDCL_OP_STAT, ok, 0, t1, t2); });
}

XRootDStatus File::Stat(bool force, ResponseHandler *h, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File4StatEbPNS_15ResponseHandlerE", File *, bool, ResponseHandler *, xrdcl_timeout_t);
    return run_async("Stat", h,
        [&] { return meta_info(this, DARSHAN_XRDCL_OP_STAT); },
        [&](ResponseHandler *x) { return real(this, force, x, to); });
}

/* ---- Sync / Truncate -------------------------------------------------- */

XRootDStatus File::Sync(xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File4SyncE", File *, xrdcl_timeout_t);
    return run_sync("Sync",
        [&] { return real(this, to); },
        [&](bool ok, double t1, double t2) {
            darshan_xrdcl_record_meta(this, DARSHAN_XRDCL_OP_SYNC, ok, 0, t1, t2); });
}

XRootDStatus File::Sync(ResponseHandler *h, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File4SyncEPNS_15ResponseHandlerE", File *, ResponseHandler *, xrdcl_timeout_t);
    return run_async("Sync", h,
        [&] { return meta_info(this, DARSHAN_XRDCL_OP_SYNC); },
        [&](ResponseHandler *x) { return real(this, x, to); });
}

XRootDStatus File::Truncate(uint64_t size, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File8TruncateEm", File *, uint64_t, xrdcl_timeout_t);
    return run_sync("Truncate",
        [&] { return real(this, size, to); },
        [&](bool ok, double t1, double t2) {
            darshan_xrdcl_record_meta(this, DARSHAN_XRDCL_OP_TRUNCATE, ok, 0, t1, t2); });
}

XRootDStatus File::Truncate(uint64_t size, ResponseHandler *h, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File8TruncateEmPNS_15ResponseHandlerE",
        File *, uint64_t, ResponseHandler *, xrdcl_timeout_t);
    return run_async("Truncate", h,
        [&] { return meta_info(this, DARSHAN_XRDCL_OP_TRUNCATE); },
        [&](ResponseHandler *x) { return real(this, size, x, to); });
}

/* ---- Read / PgRead / ReadV ------------------------------------------- */

XRootDStatus File::Read(uint64_t off, uint32_t size, void *buf, uint32_t &got, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File4ReadEmjPvRj", File *, uint64_t, uint32_t, void *, uint32_t &, xrdcl_timeout_t);
    return run_sync("Read",
        [&] { return real(this, off, size, buf, got, to); },
        [&](bool ok, double t1, double t2) {
            darshan_xrdcl_record_rw(this, DARSHAN_XRDCL_OP_READ, off,
                ok ? got : size, ok, 0, t1, t2, 0); });
}

XRootDStatus File::Read(uint64_t off, uint32_t size, void *buf, ResponseHandler *h, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File4ReadEmjPvPNS_15ResponseHandlerE",
        File *, uint64_t, uint32_t, void *, ResponseHandler *, xrdcl_timeout_t);
    /* TODO: async completions record the requested size, not the number of
     * bytes actually returned (differs near EOF). The real count is in the
     * ChunkInfo carried by the response object.
     */
    return run_async("Read", h,
        [&] { return rw_info(this, DARSHAN_XRDCL_OP_READ, off, size); },
        [&](ResponseHandler *x) { return real(this, off, size, buf, x, to); });
}

XRootDStatus File::PgRead(uint64_t off, uint32_t size, void *buf,
    std::vector<uint32_t> &cksums, uint32_t &got, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File6PgReadEmjPvRSt6vectorIjSaIjEERj",
        File *, uint64_t, uint32_t, void *, std::vector<uint32_t> &, uint32_t &, xrdcl_timeout_t);
    return run_sync("PgRead",
        [&] { return real(this, off, size, buf, cksums, got, to); },
        [&](bool ok, double t1, double t2) {
            darshan_xrdcl_record_rw(this, DARSHAN_XRDCL_OP_PGREAD, off,
                ok ? got : size, ok, 0, t1, t2, 0); });
}

XRootDStatus File::PgRead(uint64_t off, uint32_t size, void *buf, ResponseHandler *h, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File6PgReadEmjPvPNS_15ResponseHandlerE",
        File *, uint64_t, uint32_t, void *, ResponseHandler *, xrdcl_timeout_t);
    return run_async("PgRead", h,
        [&] { return rw_info(this, DARSHAN_XRDCL_OP_PGREAD, off, size); },
        [&](ResponseHandler *x) { return real(this, off, size, buf, x, to); });
}

XRootDStatus File::ReadV(uint64_t off, struct iovec *iov, int cnt, uint32_t &got, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File5ReadVEmP5ioveciRj",
        File *, uint64_t, struct iovec *, int, uint32_t &, xrdcl_timeout_t);
    return run_sync("ReadV",
        [&] { return real(this, off, iov, cnt, got, to); },
        [&](bool ok, double t1, double t2) {
            darshan_xrdcl_record_rw(this, DARSHAN_XRDCL_OP_READV, off,
                ok ? got : iov_total(iov, cnt), ok, 0, t1, t2, 0); });
}

XRootDStatus File::ReadV(uint64_t off, struct iovec *iov, int cnt, ResponseHandler *h, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File5ReadVEmP5ioveciPNS_15ResponseHandlerE",
        File *, uint64_t, struct iovec *, int, ResponseHandler *, xrdcl_timeout_t);
    return run_async("ReadV", h,
        [&] { return rw_info(this, DARSHAN_XRDCL_OP_READV, off, iov_total(iov, cnt)); },
        [&](ResponseHandler *x) { return real(this, off, iov, cnt, x, to); });
}

/* ---- Write / PgWrite / WriteV ---------------------------------------- */

XRootDStatus File::Write(uint64_t off, uint32_t size, const void *buf, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File5WriteEmjPKv", File *, uint64_t, uint32_t, const void *, xrdcl_timeout_t);
    return run_sync("Write",
        [&] { return real(this, off, size, buf, to); },
        [&](bool ok, double t1, double t2) {
            darshan_xrdcl_record_rw(this, DARSHAN_XRDCL_OP_WRITE, off, size, ok, 0, t1, t2, 0); });
}

XRootDStatus File::Write(uint64_t off, uint32_t size, const void *buf, ResponseHandler *h, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File5WriteEmjPKvPNS_15ResponseHandlerE",
        File *, uint64_t, uint32_t, const void *, ResponseHandler *, xrdcl_timeout_t);
    return run_async("Write", h,
        [&] { return rw_info(this, DARSHAN_XRDCL_OP_WRITE, off, size); },
        [&](ResponseHandler *x) { return real(this, off, size, buf, x, to); });
}

XRootDStatus File::PgWrite(uint64_t off, uint32_t size, const void *buf,
    std::vector<uint32_t> &cksums, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File7PgWriteEmjPKvRSt6vectorIjSaIjEE",
        File *, uint64_t, uint32_t, const void *, std::vector<uint32_t> &, xrdcl_timeout_t);
    return run_sync("PgWrite",
        [&] { return real(this, off, size, buf, cksums, to); },
        [&](bool ok, double t1, double t2) {
            darshan_xrdcl_record_rw(this, DARSHAN_XRDCL_OP_PGWRITE, off, size, ok, 0, t1, t2, 0); });
}

XRootDStatus File::PgWrite(uint64_t off, uint32_t size, const void *buf,
    std::vector<uint32_t> &cksums, ResponseHandler *h, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File7PgWriteEmjPKvRSt6vectorIjSaIjEEPNS_15ResponseHandlerE",
        File *, uint64_t, uint32_t, const void *, std::vector<uint32_t> &,
        ResponseHandler *, xrdcl_timeout_t);
    return run_async("PgWrite", h,
        [&] { return rw_info(this, DARSHAN_XRDCL_OP_PGWRITE, off, size); },
        [&](ResponseHandler *x) { return real(this, off, size, buf, cksums, x, to); });
}

XRootDStatus File::WriteV(uint64_t off, const struct iovec *iov, int cnt, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File6WriteVEmPK5ioveci",
        File *, uint64_t, const struct iovec *, int, xrdcl_timeout_t);
    return run_sync("WriteV",
        [&] { return real(this, off, iov, cnt, to); },
        [&](bool ok, double t1, double t2) {
            darshan_xrdcl_record_rw(this, DARSHAN_XRDCL_OP_WRITEV, off,
                iov_total(iov, cnt), ok, 0, t1, t2, 0); });
}

XRootDStatus File::WriteV(uint64_t off, const struct iovec *iov, int cnt, ResponseHandler *h, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File6WriteVEmPK5ioveciPNS_15ResponseHandlerE",
        File *, uint64_t, const struct iovec *, int, ResponseHandler *, xrdcl_timeout_t);
    return run_async("WriteV", h,
        [&] { return rw_info(this, DARSHAN_XRDCL_OP_WRITEV, off, iov_total(iov, cnt)); },
        [&](ResponseHandler *x) { return real(this, off, iov, cnt, x, to); });
}

/* ---- VectorRead / VectorWrite ---------------------------------------- */

XRootDStatus File::VectorRead(const ChunkList &c, void *buf, VectorReadInfo *&vri, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File10VectorReadERKSt6vectorINS_9ChunkInfoESaIS2_EEPvRPNS_14VectorReadInfoE",
        File *, const ChunkList &, void *, VectorReadInfo *&, xrdcl_timeout_t);
    return run_sync("VectorRead",
        [&] { return real(this, c, buf, vri, to); },
        [&](bool ok, double t1, double t2) {
            OpInfo i = vector_info(this, 0, c);
            dispatch(i, ok, 0, t1, t2); });
}

XRootDStatus File::VectorRead(const ChunkList &c, void *buf, ResponseHandler *h, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File10VectorReadERKSt6vectorINS_9ChunkInfoESaIS2_EEPvPNS_15ResponseHandlerE",
        File *, const ChunkList &, void *, ResponseHandler *, xrdcl_timeout_t);
    return run_async("VectorRead", h,
        [&] { return vector_info(this, 0, c); },
        [&](ResponseHandler *x) { return real(this, c, buf, x, to); });
}

XRootDStatus File::VectorWrite(const ChunkList &c, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File11VectorWriteERKSt6vectorINS_9ChunkInfoESaIS2_EE",
        File *, const ChunkList &, xrdcl_timeout_t);
    return run_sync("VectorWrite",
        [&] { return real(this, c, to); },
        [&](bool ok, double t1, double t2) {
            OpInfo i = vector_info(this, 1, c);
            dispatch(i, ok, 0, t1, t2); });
}

XRootDStatus File::VectorWrite(const ChunkList &c, ResponseHandler *h, xrdcl_timeout_t to)
{
    REAL("_ZN5XrdCl4File11VectorWriteERKSt6vectorINS_9ChunkInfoESaIS2_EEPNS_15ResponseHandlerE",
        File *, const ChunkList &, ResponseHandler *, xrdcl_timeout_t);
    return run_async("VectorWrite", h,
        [&] { return vector_info(this, 1, c); },
        [&](ResponseHandler *x) { return real(this, c, x, to); });
}

}  // namespace XrdCl

/* ---- File / FileSystem constructors ----------------------------------- */
/*
 * Interposed only to set the MonInfo tag before the first login (see
 * set_moninfo_once). They are plain functions carrying the mangled names of
 * the complete-object (C1) constructors rather than C++ constructor
 * definitions, so the compiler adds no member initialization of its own:
 * the real constructor does all of it on the same 'this'. Base-object (C2)
 * calls, which only a class derived from File/FileSystem would make, are
 * not interposed and simply go untagged.
 */

namespace {
template <class F> F resolve_ctor(const char *sym)
{
    F f = resolve<F>(sym);
    if(!f)
        abort();    /* cannot construct the object; continuing would crash */
    return f;
}
}  // namespace

extern "C" {
void darshan_xrdcl_File_ctor(XrdCl::File *self, bool plugins)
    __asm__("_ZN5XrdCl4FileC1Eb");
void darshan_xrdcl_File_ctor_virt(XrdCl::File *self,
    XrdCl::File::VirtRedirect virt, bool plugins)
    __asm__("_ZN5XrdCl4FileC1ENS0_12VirtRedirectEb");
void darshan_xrdcl_File_ctor_str(XrdCl::File *self, const std::string &s,
    bool plugins)
    __asm__("_ZN5XrdCl4FileC1ERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEEb");
void darshan_xrdcl_FileSystem_ctor(XrdCl::FileSystem *self,
    const XrdCl::URL &url, bool plugins)
    __asm__("_ZN5XrdCl10FileSystemC1ERKNS_3URLEb");
}

void darshan_xrdcl_File_ctor(XrdCl::File *self, bool plugins)
{
    static auto real = resolve_ctor<void (*)(XrdCl::File *, bool)>(
        "_ZN5XrdCl4FileC1Eb");
    set_moninfo_once();
    real(self, plugins);
}

void darshan_xrdcl_File_ctor_virt(XrdCl::File *self,
    XrdCl::File::VirtRedirect virt, bool plugins)
{
    static auto real = resolve_ctor<void (*)(XrdCl::File *,
        XrdCl::File::VirtRedirect, bool)>(
        "_ZN5XrdCl4FileC1ENS0_12VirtRedirectEb");
    set_moninfo_once();
    real(self, virt, plugins);
}

void darshan_xrdcl_File_ctor_str(XrdCl::File *self, const std::string &s,
    bool plugins)
{
    static auto real = resolve_ctor<void (*)(XrdCl::File *,
        const std::string &, bool)>(
        "_ZN5XrdCl4FileC1ERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEEb");
    set_moninfo_once();
    real(self, s, plugins);
}

void darshan_xrdcl_FileSystem_ctor(XrdCl::FileSystem *self,
    const XrdCl::URL &url, bool plugins)
{
    static auto real = resolve_ctor<void (*)(XrdCl::FileSystem *,
        const XrdCl::URL &, bool)>("_ZN5XrdCl10FileSystemC1ERKNS_3URLEb");
    set_moninfo_once();
    real(self, url, plugins);
}
