/*
 * Copyright (C) 2026 University of Chicago.
 * See COPYRIGHT notice in top-level directory.
 *
 */

#ifndef __DARSHAN_XRDCL_LOG_FORMAT_H
#define __DARSHAN_XRDCL_LOG_FORMAT_H

/* current XRDCL log format version */
#define DARSHAN_XRDCL_VER 2

#define XRDCL_COUNTERS \
    /* count of successful opens */\
    X(XRDCL_OPENS) \
    /* subset of XRDCL_OPENS served by a different host:port than the URL\
     * named (i.e. a redirector sent the client elsewhere) */\
    X(XRDCL_REDIRECTED_OPENS) \
    /* closes where XrdCl had moved the file to a different server since\
     * the open (error recovery); some bytes then came from a server other\
     * than the one in the record name */\
    X(XRDCL_SERVER_CHANGES) \
    /* count of contiguous reads (Read + PgRead + ReadV) */\
    X(XRDCL_READS) \
    /* subset of XRDCL_READS that were PgRead */\
    X(XRDCL_PGREADS) \
    /* subset of XRDCL_READS that were ReadV (iovec) */\
    X(XRDCL_READVS) \
    /* count of VectorRead calls (not included in XRDCL_READS) */\
    X(XRDCL_VECTOR_READS) \
    /* total chunks over all VectorRead calls */\
    X(XRDCL_VECTOR_READ_SEGS) \
    /* bytes read by VectorRead calls (a subset of XRDCL_BYTES_READ); the\
     * server reports vector-read bytes separately */\
    X(XRDCL_VECTOR_READ_BYTES) \
    /* count of contiguous writes (Write + PgWrite + WriteV) */\
    X(XRDCL_WRITES) \
    /* subset of XRDCL_WRITES that were PgWrite */\
    X(XRDCL_PGWRITES) \
    /* subset of XRDCL_WRITES that were WriteV (iovec) */\
    X(XRDCL_WRITEVS) \
    /* count of VectorWrite calls (not included in XRDCL_WRITES) */\
    X(XRDCL_VECTOR_WRITES) \
    /* total chunks over all VectorWrite calls */\
    X(XRDCL_VECTOR_WRITE_SEGS) \
    /* count of stats */\
    X(XRDCL_STATS) \
    /* count of syncs */\
    X(XRDCL_SYNCS) \
    /* count of truncates */\
    X(XRDCL_TRUNCATES) \
    /* operations whose completion status was not OK */\
    X(XRDCL_ERRORS) \
    /* operations the caller issued via an async overload */\
    X(XRDCL_ASYNC_OPS) \
    /* total bytes read (includes vector chunks) */\
    X(XRDCL_BYTES_READ) \
    /* total bytes written (includes vector chunks) */\
    X(XRDCL_BYTES_WRITTEN) \
    /* highest offset byte read */\
    X(XRDCL_MAX_BYTE_READ) \
    /* highest offset byte written */\
    X(XRDCL_MAX_BYTE_WRITTEN) \
    /* count of consecutive reads (offset == previous end + 1) */\
    X(XRDCL_CONSEC_READS) \
    /* count of consecutive writes */\
    X(XRDCL_CONSEC_WRITES) \
    /* count of sequential reads (offset > previous end) */\
    X(XRDCL_SEQ_READS) \
    /* count of sequential writes */\
    X(XRDCL_SEQ_WRITES) \
    /* number of times switched between read and write */\
    X(XRDCL_RW_SWITCHES) \
    /* size of the slowest read and write operations */\
    X(XRDCL_MAX_READ_TIME_SIZE) \
    X(XRDCL_MAX_WRITE_TIME_SIZE) \
    /* buckets for read size ranges */\
    X(XRDCL_SIZE_READ_0_100) \
    X(XRDCL_SIZE_READ_100_1K) \
    X(XRDCL_SIZE_READ_1K_10K) \
    X(XRDCL_SIZE_READ_10K_100K) \
    X(XRDCL_SIZE_READ_100K_1M) \
    X(XRDCL_SIZE_READ_1M_4M) \
    X(XRDCL_SIZE_READ_4M_10M) \
    X(XRDCL_SIZE_READ_10M_100M) \
    X(XRDCL_SIZE_READ_100M_1G) \
    X(XRDCL_SIZE_READ_1G_PLUS) \
    /* buckets for write size ranges */\
    X(XRDCL_SIZE_WRITE_0_100) \
    X(XRDCL_SIZE_WRITE_100_1K) \
    X(XRDCL_SIZE_WRITE_1K_10K) \
    X(XRDCL_SIZE_WRITE_10K_100K) \
    X(XRDCL_SIZE_WRITE_100K_1M) \
    X(XRDCL_SIZE_WRITE_1M_4M) \
    X(XRDCL_SIZE_WRITE_4M_10M) \
    X(XRDCL_SIZE_WRITE_10M_100M) \
    X(XRDCL_SIZE_WRITE_100M_1G) \
    X(XRDCL_SIZE_WRITE_1G_PLUS) \
    /* the four most frequently appearing access sizes */\
    X(XRDCL_ACCESS1_ACCESS) \
    X(XRDCL_ACCESS2_ACCESS) \
    X(XRDCL_ACCESS3_ACCESS) \
    X(XRDCL_ACCESS4_ACCESS) \
    /* count of each of the most frequent access sizes */\
    X(XRDCL_ACCESS1_COUNT) \
    X(XRDCL_ACCESS2_COUNT) \
    X(XRDCL_ACCESS3_COUNT) \
    X(XRDCL_ACCESS4_COUNT) \
    /* rank and number of bytes moved for fastest/slowest ranks */\
    X(XRDCL_FASTEST_RANK) \
    X(XRDCL_FASTEST_RANK_BYTES) \
    X(XRDCL_SLOWEST_RANK) \
    X(XRDCL_SLOWEST_RANK_BYTES) \
    /* end of counters */\
    X(XRDCL_NUM_INDICES)

#define XRDCL_F_COUNTERS \
    /* timestamp of first open */\
    X(XRDCL_F_OPEN_START_TIMESTAMP) \
    /* timestamp of first read */\
    X(XRDCL_F_READ_START_TIMESTAMP) \
    /* timestamp of first write */\
    X(XRDCL_F_WRITE_START_TIMESTAMP) \
    /* timestamp of first close */\
    X(XRDCL_F_CLOSE_START_TIMESTAMP) \
    /* timestamp of last open */\
    X(XRDCL_F_OPEN_END_TIMESTAMP) \
    /* timestamp of last read */\
    X(XRDCL_F_READ_END_TIMESTAMP) \
    /* timestamp of last write */\
    X(XRDCL_F_WRITE_END_TIMESTAMP) \
    /* timestamp of last close */\
    X(XRDCL_F_CLOSE_END_TIMESTAMP) \
    /* cumulative read time */\
    X(XRDCL_F_READ_TIME) \
    /* cumulative write time */\
    X(XRDCL_F_WRITE_TIME) \
    /* cumulative meta time */\
    X(XRDCL_F_META_TIME) \
    /* maximum read duration */\
    X(XRDCL_F_MAX_READ_TIME) \
    /* maximum write duration */\
    X(XRDCL_F_MAX_WRITE_TIME) \
    /* total i/o and meta time consumed for fastest/slowest ranks */\
    X(XRDCL_F_FASTEST_RANK_TIME) \
    X(XRDCL_F_SLOWEST_RANK_TIME) \
    /* end of counters */\
    X(XRDCL_F_NUM_INDICES)

#define X(a) a,
/* integer statistics for XRDCL file records */
enum darshan_xrdcl_indices
{
    XRDCL_COUNTERS
};

/* floating point statistics for XRDCL file records */
enum darshan_xrdcl_f_indices
{
   XRDCL_F_COUNTERS
};
#undef X

/* file record structure for XrdCl files. A record is created and stored for
 * every distinct (data server, path) opened through XrdCl::File. The record
 * name is the URL of the server that actually served the open, after any
 * redirects (XrdCl's "LastURL"), with user info, query string and fragment
 * removed: e.g. root://ds07.example.org:1094//store/f.root. A failed open
 * is named after the URL the caller asked for.
 *
 * Keying on the serving server makes a record line up with what that
 * server's own monitoring sees: one client session (identified by the
 * MonInfo tag "darshan:<jobid>:<rank>:<start_time>") opening one path.
 */
struct darshan_xrdcl_file
{
    struct darshan_base_record base_rec;
    int64_t counters[XRDCL_NUM_INDICES];
    double fcounters[XRDCL_F_NUM_INDICES];
};

#endif /* __DARSHAN_XRDCL_LOG_FORMAT_H */
