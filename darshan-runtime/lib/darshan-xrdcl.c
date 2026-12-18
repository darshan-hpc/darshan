/*
 * Copyright (C) 2026 University of Chicago.
 * See COPYRIGHT notice in top-level directory.
 *
 */

/* XRDCL module: records I/O done through the XRootD client library
 * (XrdCl::File). The interposition itself is in darshan-xrdcl-wrappers.cc;
 * this file holds the record keeping and exposes the API in darshan-xrdcl.h.
 *
 * NOTE: operations are accounted for at completion time (which for async
 * operations is on an XrdCl thread), so the sequential/consecutive counters
 * follow completion order rather than issue order. The same holds for the
 * order of DXT trace segments (each segment's start/end times are correct).
 */

#define _XOPEN_SOURCE 500
#define _GNU_SOURCE

#include "darshan-runtime-config.h"
#include <stdio.h>
#include <unistd.h>
#include <string.h>
#include <stdlib.h>
#include <errno.h>
#include <search.h>
#include <assert.h>
#include <pthread.h>

#include "uthash.h"
#include "darshan.h"
#include "darshan-common.h"
#include "darshan-dxt.h"
#include "darshan-xrdcl.h"

/* runtime state kept for each file record. The same struct is reachable
 * through two hashes: by Darshan record id (always) and by the XrdCl::File*
 * (only while the file is open).
 */
struct xrdcl_file_record_ref
{
    struct darshan_xrdcl_file *file_rec;
    enum darshan_io_type last_io_type;
    double last_meta_end;
    double last_read_end;
    double last_write_end;
    int64_t last_byte_read;
    int64_t last_byte_written;
    void *access_root;
    int access_count;
    char server[256];   /* host:port from the record name */
};

struct xrdcl_runtime
{
    void *rec_id_hash;
    void *file_hash;
    int file_rec_count;
    int frozen;
};

static void xrdcl_runtime_initialize(void);
static struct xrdcl_file_record_ref *xrdcl_track_new_file_record(
    darshan_record_id rec_id, const char *path);
static void xrdcl_finalize_file_records(void *rec_ref_p, void *user_ptr);
static void xrdcl_output(void **xrdcl_buf, int *xrdcl_buf_sz);
static void xrdcl_cleanup(void);

static struct xrdcl_runtime *xrdcl_runtime = NULL;
static pthread_mutex_t xrdcl_runtime_mutex = PTHREAD_RECURSIVE_MUTEX_INITIALIZER_NP;
static int xrdcl_runtime_init_attempted = 0;
static int my_rank = -1;

#define XRDCL_LOCK() pthread_mutex_lock(&xrdcl_runtime_mutex)
#define XRDCL_UNLOCK() pthread_mutex_unlock(&xrdcl_runtime_mutex)

/* Common prologue of every public entry point (these return void). On
 * return from the macro the lock is held and xrdcl_runtime is valid and not
 * frozen. This is also what makes completions that arrive after Darshan has
 * shut down harmless.
 */
#define XRDCL_PRE_RECORD() do { \
    if(darshan_core_disabled_instrumentation()) return; \
    XRDCL_LOCK(); \
    if(!xrdcl_runtime && !xrdcl_runtime_init_attempted) \
        xrdcl_runtime_initialize(); \
    if(!xrdcl_runtime || xrdcl_runtime->frozen) { \
        XRDCL_UNLOCK(); \
        return; \
    } \
} while(0)

#define XRDCL_POST_RECORD() XRDCL_UNLOCK()

double darshan_xrdcl_wtime(void)
{
    return darshan_core_wtime();
}

int darshan_xrdcl_moninfo_tag(char *buf, size_t len)
{
    int64_t jobid, start;
    long long zero_sec, zero_nsec;
    double zero;
    int rank, n;

    if(darshan_core_disabled_instrumentation())
        return -1;

    /* initialize here too, so my_rank is valid before the first record */
    XRDCL_LOCK();
    if(!xrdcl_runtime && !xrdcl_runtime_init_attempted)
        xrdcl_runtime_initialize();
    rank = my_rank;
    XRDCL_UNLOCK();
    if(!xrdcl_runtime)
        return -1;

    if(darshan_core_get_job_ident(&jobid, &start) != 0)
        return -1;

    /* time zero of this log's relative timestamps (darshan_core_wtime() is
     * measured from it); a few ms before the header's start_time */
    zero = darshan_core_wtime_absolute() - darshan_core_wtime();
    zero_sec = (long long)zero;
    zero_nsec = (long long)((zero - (double)zero_sec) * 1e9);
    if(zero_nsec > 999999999) zero_nsec = 999999999;

    n = snprintf(buf, len, "darshan:%lld:%d:%lld.%09lld", (long long)jobid,
                 rank, zero_sec, zero_nsec);
    return (n > 0 && (size_t)n < len) ? 0 : -1;
}

/* Split "scheme://[user@]host[:port]/path[?query][#frag]".
 * On return *auth points at host, *auth_len covers host[:port], and *path
 * points at the path (or the end of the string). Returns the scheme length,
 * or -1 if url has no "://".
 */
static int xrdcl_split_url(const char *url, const char **auth,
    size_t *auth_len, const char **path)
{
    const char *p = strstr(url, "://");
    const char *a, *at, *slash;
    size_t alen;

    if(!p)
        return -1;
    a = p + 3;
    slash = a + strcspn(a, "/?#");
    at = memchr(a, '@', slash - a);
    if(at)
        a = at + 1;
    alen = slash - a;
    *auth = a;
    *auth_len = alen;
    *path = slash;
    return (int)(p - url);
}

/* "host:port" for a URL into buf, filling in XRootD's default port so
 * root://h//f and root://h:1094//f compare equal. Empty if unparseable.
 */
static void xrdcl_endpoint(const char *url, char *buf, size_t len)
{
    const char *auth, *path;
    size_t alen;
    int slen = url ? xrdcl_split_url(url, &auth, &alen, &path) : -1;
    int has_port;

    buf[0] = '\0';
    if(slen < 0)
        return;
    /* a ':' after any IPv6 ']' means an explicit port */
    {
        const char *rb = memchr(auth, ']', alen);
        const char *from = rb ? rb : auth;
        has_port = memchr(from, ':', alen - (from - auth)) != NULL;
    }
    if(!has_port && slen >= 4 &&
       (strncmp(url, "root", 4) == 0 || strncmp(url, "xroot", 5) == 0))
        snprintf(buf, len, "%.*s:1094", (int)alen, auth);
    else
        snprintf(buf, len, "%.*s", (int)alen, auth);
}

/* the record name: url without user info, query string or fragment */
static void xrdcl_record_name(const char *url, char *buf, size_t len)
{
    const char *auth, *path;
    size_t alen;
    int slen = xrdcl_split_url(url, &auth, &alen, &path);

    if(slen < 0)
        snprintf(buf, len, "%.*s", (int)strcspn(url, "?#"), url);
    else
        snprintf(buf, len, "%.*s://%.*s%.*s", slen, url, (int)alen, auth,
                 (int)strcspn(path, "?#"), path);
}

static inline struct xrdcl_file_record_ref *xrdcl_lookup_fh(const void *fh)
{
    return darshan_lookup_record_ref(xrdcl_runtime->file_hash,
        (void *)&fh, sizeof(fh));
}

/* update a start/end timestamp pair */
static inline void xrdcl_stamp(struct darshan_xrdcl_file *f, int start_ctr,
    int end_ctr, double t1, double t2)
{
    if(f->fcounters[start_ctr] == 0 || f->fcounters[start_ctr] > t1)
        f->fcounters[start_ctr] = t1;
    if(f->fcounters[end_ctr] < t2)
        f->fcounters[end_ctr] = t2;
}

static void xrdcl_account_meta_time(struct xrdcl_file_record_ref *r,
    double t1, double t2)
{
    DARSHAN_TIMER_INC_NO_OVERLAP(r->file_rec->fcounters[XRDCL_F_META_TIME],
        t1, t2, r->last_meta_end);
}

/* per-access accounting: bytes, size histogram, common sizes, sequential
 * and consecutive counters, max byte. Called once per contiguous access,
 * and once per chunk for vector operations.
 */
static void xrdcl_account_access(struct xrdcl_file_record_ref *r, int is_write,
    int64_t offset, int64_t length)
{
    struct darshan_xrdcl_file *f = r->file_rec;
    struct darshan_common_val_counter *cvc;
    int64_t last_byte = offset + length - 1;

    if(is_write)
    {
        if(offset > r->last_byte_written)
            f->counters[XRDCL_SEQ_WRITES] += 1;
        if(offset == (r->last_byte_written + 1))
            f->counters[XRDCL_CONSEC_WRITES] += 1;
        r->last_byte_written = last_byte;
        if(f->counters[XRDCL_MAX_BYTE_WRITTEN] < last_byte)
            f->counters[XRDCL_MAX_BYTE_WRITTEN] = last_byte;
        f->counters[XRDCL_BYTES_WRITTEN] += length;
        DARSHAN_BUCKET_INC(&(f->counters[XRDCL_SIZE_WRITE_0_100]), length);
    }
    else
    {
        if(offset > r->last_byte_read)
            f->counters[XRDCL_SEQ_READS] += 1;
        if(offset == (r->last_byte_read + 1))
            f->counters[XRDCL_CONSEC_READS] += 1;
        r->last_byte_read = last_byte;
        if(f->counters[XRDCL_MAX_BYTE_READ] < last_byte)
            f->counters[XRDCL_MAX_BYTE_READ] = last_byte;
        f->counters[XRDCL_BYTES_READ] += length;
        DARSHAN_BUCKET_INC(&(f->counters[XRDCL_SIZE_READ_0_100]), length);
    }

    cvc = darshan_track_common_val_counters(&r->access_root, &length, 1,
        &r->access_count);
    if(cvc) DARSHAN_UPDATE_COMMON_VAL_COUNTERS(
        &(f->counters[XRDCL_ACCESS1_ACCESS]),
        &(f->counters[XRDCL_ACCESS1_COUNT]),
        cvc->vals, 1, cvc->freq, 0);
}

/* per-call accounting: r/w switches, timestamps, durations. 'size' is the
 * total number of bytes moved by the call.
 */
static void xrdcl_account_io_time(struct xrdcl_file_record_ref *r, int is_write,
    int64_t size, double t1, double t2)
{
    struct darshan_xrdcl_file *f = r->file_rec;
    double elapsed = t2 - t1;

    if(is_write)
    {
        if(r->last_io_type == DARSHAN_IO_READ)
            f->counters[XRDCL_RW_SWITCHES] += 1;
        r->last_io_type = DARSHAN_IO_WRITE;
        xrdcl_stamp(f, XRDCL_F_WRITE_START_TIMESTAMP,
            XRDCL_F_WRITE_END_TIMESTAMP, t1, t2);
        if(f->fcounters[XRDCL_F_MAX_WRITE_TIME] < elapsed)
        {
            f->fcounters[XRDCL_F_MAX_WRITE_TIME] = elapsed;
            f->counters[XRDCL_MAX_WRITE_TIME_SIZE] = size;
        }
        DARSHAN_TIMER_INC_NO_OVERLAP(f->fcounters[XRDCL_F_WRITE_TIME],
            t1, t2, r->last_write_end);
    }
    else
    {
        if(r->last_io_type == DARSHAN_IO_WRITE)
            f->counters[XRDCL_RW_SWITCHES] += 1;
        r->last_io_type = DARSHAN_IO_READ;
        xrdcl_stamp(f, XRDCL_F_READ_START_TIMESTAMP,
            XRDCL_F_READ_END_TIMESTAMP, t1, t2);
        if(f->fcounters[XRDCL_F_MAX_READ_TIME] < elapsed)
        {
            f->fcounters[XRDCL_F_MAX_READ_TIME] = elapsed;
            f->counters[XRDCL_MAX_READ_TIME_SIZE] = size;
        }
        DARSHAN_TIMER_INC_NO_OVERLAP(f->fcounters[XRDCL_F_READ_TIME],
            t1, t2, r->last_read_end);
    }
}

void darshan_xrdcl_record_open(const void *fh, const char *url,
    const char *served_url, int ok, int is_async, double t1, double t2)
{
    char name[4096];
    char asked[256], served[256];
    darshan_record_id rec_id;
    struct xrdcl_file_record_ref *rec_ref;
    int have_served = (served_url && *served_url);

    /* a failed open has no record to attach the error to */
    if(!ok || !url)
        return;

    XRDCL_PRE_RECORD();

    /* name the record after the server that served the open */
    xrdcl_record_name(have_served ? served_url : url, name, sizeof(name));

    rec_id = darshan_core_gen_record_id(name);

    rec_ref = darshan_lookup_record_ref(xrdcl_runtime->rec_id_hash,
        &rec_id, sizeof(darshan_record_id));
    if(!rec_ref)
        rec_ref = xrdcl_track_new_file_record(rec_id, name);
    if(!rec_ref)
    {
        XRDCL_POST_RECORD();
        return;
    }

    /* a File object can be closed and reopened (possibly on another URL) */
    darshan_delete_record_ref(&(xrdcl_runtime->file_hash), (void *)&fh, sizeof(fh));
    if(!darshan_add_record_ref(&(xrdcl_runtime->file_hash), (void *)&fh,
        sizeof(fh), rec_ref))
    {
        XRDCL_POST_RECORD();
        return;
    }

    rec_ref->file_rec->counters[XRDCL_OPENS] += 1;
    if(have_served)
    {
        xrdcl_endpoint(url, asked, sizeof(asked));
        xrdcl_endpoint(served_url, served, sizeof(served));
        if(asked[0] && served[0] && strcmp(asked, served) != 0)
            rec_ref->file_rec->counters[XRDCL_REDIRECTED_OPENS] += 1;
    }
    if(is_async)
        rec_ref->file_rec->counters[XRDCL_ASYNC_OPS] += 1;
    xrdcl_stamp(rec_ref->file_rec, XRDCL_F_OPEN_START_TIMESTAMP,
        XRDCL_F_OPEN_END_TIMESTAMP, t1, t2);
    xrdcl_account_meta_time(rec_ref, t1, t2);

    XRDCL_POST_RECORD();
}

void darshan_xrdcl_record_close(const void *fh, const char *cur_url, int ok,
    int is_async, double t1, double t2)
{
    struct xrdcl_file_record_ref *rec_ref;
    char now[256];

    XRDCL_PRE_RECORD();

    rec_ref = xrdcl_lookup_fh(fh);
    if(rec_ref)
    {
        if(!ok)
            rec_ref->file_rec->counters[XRDCL_ERRORS] += 1;
        if(is_async)
            rec_ref->file_rec->counters[XRDCL_ASYNC_OPS] += 1;
        if(cur_url && *cur_url && rec_ref->server[0])
        {
            xrdcl_endpoint(cur_url, now, sizeof(now));
            if(now[0] && strcmp(now, rec_ref->server) != 0)
                rec_ref->file_rec->counters[XRDCL_SERVER_CHANGES] += 1;
        }
        xrdcl_stamp(rec_ref->file_rec, XRDCL_F_CLOSE_START_TIMESTAMP,
            XRDCL_F_CLOSE_END_TIMESTAMP, t1, t2);
        xrdcl_account_meta_time(rec_ref, t1, t2);
        /* keep the record (rec_id_hash), forget this File object */
        darshan_delete_record_ref(&(xrdcl_runtime->file_hash),
            (void *)&fh, sizeof(fh));
    }

    XRDCL_POST_RECORD();
}

/* DXT: one segment per contiguous access, or per chunk of a vector op.
 * Caller holds the XRDCL lock; dxt_xrdcl_* takes the DXT lock inside it,
 * matching the POSIX -> DXT lock order.
 */
static void xrdcl_dxt_trace(struct xrdcl_file_record_ref *r, int is_write,
    int64_t offset, int64_t length, double t1, double t2, uint64_t tid)
{
    darshan_record_id id = r->file_rec->base_rec.id;
    unsigned long t = tid ? (unsigned long)tid : (unsigned long)pthread_self();

    if(is_write)
        dxt_xrdcl_write(id, offset, length, t1, t2, t);
    else
        dxt_xrdcl_read(id, offset, length, t1, t2, t);
}

void darshan_xrdcl_record_rw(const void *fh, enum darshan_xrdcl_op op,
    uint64_t offset, uint64_t length, int ok, int is_async,
    double t1, double t2, uint64_t tid)
{
    struct xrdcl_file_record_ref *rec_ref;
    int is_write;
    int64_t *c;

    XRDCL_PRE_RECORD();

    rec_ref = xrdcl_lookup_fh(fh);
    if(!rec_ref)
    {
        XRDCL_POST_RECORD();
        return;
    }
    c = rec_ref->file_rec->counters;

    if(is_async)
        c[XRDCL_ASYNC_OPS] += 1;
    if(!ok)
    {
        c[XRDCL_ERRORS] += 1;
        XRDCL_POST_RECORD();
        return;
    }

    is_write = (op == DARSHAN_XRDCL_OP_WRITE || op == DARSHAN_XRDCL_OP_PGWRITE ||
                op == DARSHAN_XRDCL_OP_WRITEV);
    if(is_write)
    {
        c[XRDCL_WRITES] += 1;
        if(op == DARSHAN_XRDCL_OP_PGWRITE) c[XRDCL_PGWRITES] += 1;
        if(op == DARSHAN_XRDCL_OP_WRITEV) c[XRDCL_WRITEVS] += 1;
    }
    else
    {
        c[XRDCL_READS] += 1;
        if(op == DARSHAN_XRDCL_OP_PGREAD) c[XRDCL_PGREADS] += 1;
        if(op == DARSHAN_XRDCL_OP_READV) c[XRDCL_READVS] += 1;
    }

    xrdcl_account_access(rec_ref, is_write, (int64_t)offset, (int64_t)length);
    xrdcl_account_io_time(rec_ref, is_write, (int64_t)length, t1, t2);
    xrdcl_dxt_trace(rec_ref, is_write, (int64_t)offset, (int64_t)length,
        t1, t2, tid);

    XRDCL_POST_RECORD();
}

void darshan_xrdcl_record_vector(const void *fh, int is_write, int nseg,
    const uint64_t *offsets, const uint32_t *lengths, int ok, int is_async,
    double t1, double t2, uint64_t tid)
{
    struct xrdcl_file_record_ref *rec_ref;
    int64_t *c;
    int64_t total = 0;
    int i;

    XRDCL_PRE_RECORD();

    rec_ref = xrdcl_lookup_fh(fh);
    if(!rec_ref)
    {
        XRDCL_POST_RECORD();
        return;
    }
    c = rec_ref->file_rec->counters;

    if(is_async)
        c[XRDCL_ASYNC_OPS] += 1;
    if(!ok)
    {
        c[XRDCL_ERRORS] += 1;
        XRDCL_POST_RECORD();
        return;
    }

    if(is_write)
    {
        c[XRDCL_VECTOR_WRITES] += 1;
        c[XRDCL_VECTOR_WRITE_SEGS] += nseg;
    }
    else
    {
        c[XRDCL_VECTOR_READS] += 1;
        c[XRDCL_VECTOR_READ_SEGS] += nseg;
    }

    for(i = 0; i < nseg; i++)
    {
        xrdcl_account_access(rec_ref, is_write, (int64_t)offsets[i],
            (int64_t)lengths[i]);
        total += lengths[i];
        /* every chunk gets its own DXT segment, all with the call's times */
        xrdcl_dxt_trace(rec_ref, is_write, (int64_t)offsets[i],
            (int64_t)lengths[i], t1, t2, tid);
    }
    if(!is_write)
        c[XRDCL_VECTOR_READ_BYTES] += total;
    /* time is attributed once for the whole call */
    xrdcl_account_io_time(rec_ref, is_write, total, t1, t2);

    XRDCL_POST_RECORD();
}

void darshan_xrdcl_record_meta(const void *fh, enum darshan_xrdcl_op op,
    int ok, int is_async, double t1, double t2)
{
    struct xrdcl_file_record_ref *rec_ref;
    int64_t *c;

    XRDCL_PRE_RECORD();

    rec_ref = xrdcl_lookup_fh(fh);
    if(!rec_ref)
    {
        XRDCL_POST_RECORD();
        return;
    }
    c = rec_ref->file_rec->counters;

    if(is_async)
        c[XRDCL_ASYNC_OPS] += 1;
    if(!ok)
        c[XRDCL_ERRORS] += 1;
    else if(op == DARSHAN_XRDCL_OP_STAT)
        c[XRDCL_STATS] += 1;
    else if(op == DARSHAN_XRDCL_OP_SYNC)
        c[XRDCL_SYNCS] += 1;
    else if(op == DARSHAN_XRDCL_OP_TRUNCATE)
        c[XRDCL_TRUNCATES] += 1;
    xrdcl_account_meta_time(rec_ref, t1, t2);

    XRDCL_POST_RECORD();
}

/**********************************************************
 * Internal functions for manipulating XRDCL module state *
 **********************************************************/

static void xrdcl_runtime_initialize(void)
{
    int ret;
    size_t xrdcl_rec_count;
    darshan_module_funcs mod_funcs = {
        .mod_output_func = &xrdcl_output,
        .mod_cleanup_func = &xrdcl_cleanup
        };

    /* if this attempt at initializing fails, we won't try again */
    xrdcl_runtime_init_attempted = 1;

    /* try to store a default number of records for this module */
    xrdcl_rec_count = DARSHAN_DEF_MOD_REC_COUNT;

    /* register the XRDCL module with darshan core */
    ret = darshan_core_register_module(
        DARSHAN_XRDCL_MOD,
        mod_funcs,
        sizeof(struct darshan_xrdcl_file),
        &xrdcl_rec_count,
        &my_rank,
        NULL);
    if(ret < 0)
        return;

    xrdcl_runtime = malloc(sizeof(*xrdcl_runtime));
    if(!xrdcl_runtime)
    {
        darshan_core_unregister_module(DARSHAN_XRDCL_MOD);
        return;
    }
    memset(xrdcl_runtime, 0, sizeof(*xrdcl_runtime));

    /* allow DXT module to initialize if needed */
    dxt_xrdcl_runtime_initialize();
}

static struct xrdcl_file_record_ref *xrdcl_track_new_file_record(
    darshan_record_id rec_id, const char *path)
{
    struct darshan_xrdcl_file *file_rec = NULL;
    struct xrdcl_file_record_ref *rec_ref = NULL;
    int ret;

    rec_ref = malloc(sizeof(*rec_ref));
    if(!rec_ref)
        return(NULL);
    memset(rec_ref, 0, sizeof(*rec_ref));

    /* add a reference to this file record based on record id */
    ret = darshan_add_record_ref(&(xrdcl_runtime->rec_id_hash), &rec_id,
        sizeof(darshan_record_id), rec_ref);
    if(ret == 0)
    {
        free(rec_ref);
        return(NULL);
    }

    /* register the actual file record with darshan-core so it is persisted
     * in the log file
     */
    file_rec = darshan_core_register_record(
        rec_id,
        path,
        DARSHAN_XRDCL_MOD,
        sizeof(struct darshan_xrdcl_file),
        NULL);
    if(!file_rec)
    {
        darshan_delete_record_ref(&(xrdcl_runtime->rec_id_hash),
            &rec_id, sizeof(darshan_record_id));
        free(rec_ref);
        return(NULL);
    }

    file_rec->base_rec.id = rec_id;
    file_rec->base_rec.rank = my_rank;
    rec_ref->file_rec = file_rec;
    xrdcl_endpoint(path, rec_ref->server, sizeof(rec_ref->server));
    xrdcl_runtime->file_rec_count++;

    return(rec_ref);
}

static void xrdcl_finalize_file_records(void *rec_ref_p, void *user_ptr)
{
    struct xrdcl_file_record_ref *rec_ref =
        (struct xrdcl_file_record_ref *)rec_ref_p;

    tdestroy(rec_ref->access_root, free);
    return;
}

static void xrdcl_output(void **xrdcl_buf, int *xrdcl_buf_sz)
{
    XRDCL_LOCK();
    assert(xrdcl_runtime);

    /* every record has at least one successful open, so keep them all; just
     * pass back our updated total buffer size -- no need to update buffer
     */
    *xrdcl_buf_sz = xrdcl_runtime->file_rec_count *
        sizeof(struct darshan_xrdcl_file);

    /* late completions must not touch records after this point */
    xrdcl_runtime->frozen = 1;

    XRDCL_UNLOCK();
}

static void xrdcl_cleanup(void)
{
    XRDCL_LOCK();
    assert(xrdcl_runtime);

    /* cleanup internal structures used for instrumenting. Each rec_ref is
     * in rec_id_hash exactly once, so only that hash frees them.
     */
    darshan_iter_record_refs(xrdcl_runtime->rec_id_hash,
        &xrdcl_finalize_file_records, NULL);
    darshan_clear_record_refs(&(xrdcl_runtime->file_hash), 0);
    darshan_clear_record_refs(&(xrdcl_runtime->rec_id_hash), 1);

    free(xrdcl_runtime);
    xrdcl_runtime = NULL;
    xrdcl_runtime_init_attempted = 0;

    XRDCL_UNLOCK();
}

/*
 * Local variables:
 *  c-indent-level: 4
 *  c-basic-offset: 4
 * End:
 *
 * vim: ts=8 sts=4 sw=4 expandtab
 */
