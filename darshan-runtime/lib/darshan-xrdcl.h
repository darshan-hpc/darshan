/*
 * Copyright (C) 2026 University of Chicago.
 * See COPYRIGHT notice in top-level directory.
 *
 */

/* Interface between the C++ XrdCl interposition layer
 * (darshan-xrdcl-wrappers.cc) and the C XRDCL module (darshan-xrdcl.c).
 * Plain C so that the C++ side does not need any Darshan runtime headers.
 */

#ifndef __DARSHAN_XRDCL_H
#define __DARSHAN_XRDCL_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

enum darshan_xrdcl_op {
    DARSHAN_XRDCL_OP_READ, DARSHAN_XRDCL_OP_PGREAD, DARSHAN_XRDCL_OP_READV,
    DARSHAN_XRDCL_OP_WRITE, DARSHAN_XRDCL_OP_PGWRITE, DARSHAN_XRDCL_OP_WRITEV,
    DARSHAN_XRDCL_OP_STAT, DARSHAN_XRDCL_OP_SYNC, DARSHAN_XRDCL_OP_TRUNCATE
};

/* Elapsed time on Darshan's clock (wraps darshan_core_wtime()). */
double darshan_xrdcl_wtime(void);

/* Write this process's XRootD monitoring tag into buf:
 *   darshan:<jobid>:<rank>:<sec>.<nsec>
 * jobid is the log header's. <sec>.<nsec> is the wall-clock time zero of
 * this process's relative timestamps (what darshan_core_wtime() measures
 * from), so a server can record times on the same scale. It precedes the
 * header's start_time by a few milliseconds, so its <sec> equals start_time
 * or start_time - 1 (under MPI the header's start_time is the minimum over
 * ranks, so match it loosely).
 * The wrappers hand it to XrdCl as "MonInfo" so that it reaches the server's
 * monitoring stream (the "&y=" field of the user login record). The server's
 * monitoring identity replaces the client pid with a server session id, so
 * this tag is the only thing in stock monitoring that names the client
 * process. Returns 0 on success, -1 if instrumentation is off or buf is too
 * small.
 */
int darshan_xrdcl_moninfo_tag(char *buf, size_t len);

/* All of the following:
 *  - may be called from any thread, including XrdCl's internal threads
 *  - are no-ops when Darshan is disabled, the module failed to initialize,
 *    or the module is frozen/shut down
 *  - fh is the XrdCl::File* used only as an opaque hash key
 *  - ok != 0 means the operation completed successfully
 *  - is_async != 0 means the caller used an async overload
 *  - tid (rw/vector only) is the pthread id of the thread that issued the
 *    call, for DXT tracing; 0 means "the calling thread". Async completions
 *    run on XrdCl worker threads, so the wrappers capture the issuer's id.
 */
/* url is what the caller asked for; served_url is XrdCl's "LastURL" after
 * the open (the data server that served it, after redirects), or NULL/""
 * if unknown. The record is named after served_url when given.
 */
void darshan_xrdcl_record_open(const void *fh, const char *url,
                               const char *served_url, int ok,
                               int is_async, double t1, double t2);
/* cur_url is "LastURL" just before the close, or NULL/""; a different
 * server than at open time counts as XRDCL_SERVER_CHANGES.
 */
void darshan_xrdcl_record_close(const void *fh, const char *cur_url, int ok,
                                int is_async, double t1, double t2);
/* contiguous read/write: READ, PGREAD, READV, WRITE, PGWRITE, WRITEV */
void darshan_xrdcl_record_rw(const void *fh, enum darshan_xrdcl_op op,
                             uint64_t offset, uint64_t length, int ok,
                             int is_async, double t1, double t2,
                             uint64_t tid);
/* VectorRead/VectorWrite: nseg chunks */
void darshan_xrdcl_record_vector(const void *fh, int is_write, int nseg,
                                 const uint64_t *offsets,
                                 const uint32_t *lengths, int ok,
                                 int is_async, double t1, double t2,
                                 uint64_t tid);
/* STAT, SYNC, TRUNCATE */
void darshan_xrdcl_record_meta(const void *fh, enum darshan_xrdcl_op op,
                               int ok, int is_async, double t1, double t2);

#ifdef __cplusplus
}
#endif

#endif
