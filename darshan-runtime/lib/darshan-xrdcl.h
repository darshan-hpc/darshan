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
void darshan_xrdcl_record_open(const void *fh, const char *url, int ok,
                               int is_async, double t1, double t2);
void darshan_xrdcl_record_close(const void *fh, int ok, int is_async,
                                double t1, double t2);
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
