/*
 * Copyright (C) 2026 University of Chicago.
 * See COPYRIGHT notice in top-level directory.
 *
 */

#define _GNU_SOURCE
#include "darshan-util-config.h"
#include <stdio.h>
#include <string.h>
#include <assert.h>
#include <stdlib.h>
#include <unistd.h>
#include <inttypes.h>
#include <errno.h>

#include "darshan-logutils.h"

/* counter name strings for the XRDCL module */
#define X(a) #a,
char *xrdcl_counter_names[] = {
    XRDCL_COUNTERS
};

char *xrdcl_f_counter_names[] = {
    XRDCL_F_COUNTERS
};
#undef X

static int darshan_log_get_xrdcl_file(darshan_fd fd, void** xrdcl_buf_p);
static int darshan_log_put_xrdcl_file(darshan_fd fd, void* xrdcl_buf);
static void darshan_log_print_xrdcl_file(void *file_rec,
    char *file_name, char *mnt_pt, char *fs_type);
static void darshan_log_print_xrdcl_description(int ver);
static void darshan_log_print_xrdcl_file_diff(void *file_rec1, char *file_name1,
    void *file_rec2, char *file_name2);
static void darshan_log_agg_xrdcl_files(void *rec, void *agg_rec, int init_flag);
static int darshan_log_sizeof_xrdcl_file(void* xrdcl_buf_p);
static int darshan_log_record_metrics_xrdcl_file(void* xrdcl_buf_p,
                                                 uint64_t* rec_id,
                                                 int64_t* r_bytes,
                                                 int64_t* w_bytes,
                                                 int64_t* max_offset,
                                                 double* io_total_time,
                                                 double* md_only_time,
                                                 double* rw_only_time,
                                                 int64_t* rank,
                                                 int64_t* nprocs);

struct darshan_mod_logutil_funcs xrdcl_logutils =
{
    .log_get_record = &darshan_log_get_xrdcl_file,
    .log_put_record = &darshan_log_put_xrdcl_file,
    .log_print_record = &darshan_log_print_xrdcl_file,
    .log_print_description = &darshan_log_print_xrdcl_description,
    .log_print_diff = &darshan_log_print_xrdcl_file_diff,
    .log_agg_records = &darshan_log_agg_xrdcl_files,
    .log_sizeof_record = &darshan_log_sizeof_xrdcl_file,
    .log_record_metrics = &darshan_log_record_metrics_xrdcl_file
};

static int darshan_log_sizeof_xrdcl_file(void* xrdcl_buf_p)
{
    /* xrdcl records have a fixed size */
    return(sizeof(struct darshan_xrdcl_file));
}

static int darshan_log_record_metrics_xrdcl_file(void* xrdcl_buf_p,
                                         uint64_t* rec_id,
                                         int64_t* r_bytes,
                                         int64_t* w_bytes,
                                         int64_t* max_offset,
                                         double* io_total_time,
                                         double* md_only_time,
                                         double* rw_only_time,
                                         int64_t* rank,
                                         int64_t* nprocs)
{
    struct darshan_xrdcl_file *xrdcl_rec = (struct darshan_xrdcl_file *)xrdcl_buf_p;

    *rec_id = xrdcl_rec->base_rec.id;
    *r_bytes = xrdcl_rec->counters[XRDCL_BYTES_READ];
    *w_bytes = xrdcl_rec->counters[XRDCL_BYTES_WRITTEN];

    /* the xrdcl module doesn't report this */
    *max_offset = -1;

    *rank = xrdcl_rec->base_rec.rank;
    /* nprocs is 1 per record, unless rank is negative, in which case we
     * report -1 as the rank value to represent "all"
     */
    if(xrdcl_rec->base_rec.rank < 0)
        *nprocs = -1;
    else
        *nprocs = 1;

    if(xrdcl_rec->base_rec.rank < 0) {
        /* shared file records populate a counter with the slowest rank time
         * (derived during reduction).  They do not have a breakdown of meta
         * and rw time, though.
         */
        *io_total_time = xrdcl_rec->fcounters[XRDCL_F_SLOWEST_RANK_TIME];
        *md_only_time = 0;
        *rw_only_time = 0;
    }
    else {
        /* non-shared records have separate meta, read, and write values
         * that we can combine as needed
         */
        *io_total_time = xrdcl_rec->fcounters[XRDCL_F_META_TIME] +
                         xrdcl_rec->fcounters[XRDCL_F_READ_TIME] +
                         xrdcl_rec->fcounters[XRDCL_F_WRITE_TIME];
        *md_only_time = xrdcl_rec->fcounters[XRDCL_F_META_TIME];
        *rw_only_time = xrdcl_rec->fcounters[XRDCL_F_READ_TIME] +
                        xrdcl_rec->fcounters[XRDCL_F_WRITE_TIME];
    }

    return(0);
}

static int darshan_log_get_xrdcl_file(darshan_fd fd, void** xrdcl_buf_p)
{
    struct darshan_xrdcl_file *file = *((struct darshan_xrdcl_file **)xrdcl_buf_p);
    int rec_len;
    int i;
    int ret = -1;

    if(fd->mod_map[DARSHAN_XRDCL_MOD].len == 0)
        return(0);

    /* version 1 (unreleased development logs) had a different counter
     * layout and is not translated */
    if(fd->mod_ver[DARSHAN_XRDCL_MOD] < DARSHAN_XRDCL_VER ||
        fd->mod_ver[DARSHAN_XRDCL_MOD] > DARSHAN_XRDCL_VER)
    {
        fprintf(stderr, "Error: Invalid XRDCL module version number (got %d)\n",
            fd->mod_ver[DARSHAN_XRDCL_MOD]);
        return(-1);
    }

    if(*xrdcl_buf_p == NULL)
    {
        file = malloc(sizeof(*file));
        if(!file)
            return(-1);
    }

    if(fd->mod_ver[DARSHAN_XRDCL_MOD] == DARSHAN_XRDCL_VER)
    {
        /* log format is in current version, so we don't need to do any
         * translation of counters while reading
         */
        rec_len = sizeof(struct darshan_xrdcl_file);
        ret = darshan_log_get_mod(fd, DARSHAN_XRDCL_MOD, file, rec_len);
    }
    else
    {
        assert(0);
    }

    if(*xrdcl_buf_p == NULL)
    {
        if(ret == rec_len)
            *xrdcl_buf_p = file;
        else
            free(file);
    }

    if(ret < 0)
        return(-1);
    else if(ret < rec_len)
        return(0);
    else
    {
        /* if the read was successful, do any necessary byte-swapping */
        if(fd->swap_flag)
        {
            DARSHAN_BSWAP64(&file->base_rec.id);
            DARSHAN_BSWAP64(&file->base_rec.rank);
            for(i=0; i<XRDCL_NUM_INDICES; i++)
                DARSHAN_BSWAP64(&file->counters[i]);
            for(i=0; i<XRDCL_F_NUM_INDICES; i++)
                DARSHAN_BSWAP64(&file->fcounters[i]);
        }

        return(1);
    }
}

static int darshan_log_put_xrdcl_file(darshan_fd fd, void* xrdcl_buf)
{
    struct darshan_xrdcl_file *file = (struct darshan_xrdcl_file *)xrdcl_buf;
    int ret;

    ret = darshan_log_put_mod(fd, DARSHAN_XRDCL_MOD, file,
        sizeof(struct darshan_xrdcl_file), DARSHAN_XRDCL_VER);
    if(ret < 0)
        return(-1);

    return(0);
}

static void darshan_log_print_xrdcl_file(void *file_rec, char *file_name,
    char *mnt_pt, char *fs_type)
{
    int i;
    struct darshan_xrdcl_file *xrdcl_file_rec =
        (struct darshan_xrdcl_file *)file_rec;

    /* URLs have no mount point or file system type */
    mnt_pt = "N/A";
    fs_type = "N/A";

    for(i=0; i<XRDCL_NUM_INDICES; i++)
    {
        DARSHAN_D_COUNTER_PRINT(darshan_module_names[DARSHAN_XRDCL_MOD],
            xrdcl_file_rec->base_rec.rank, xrdcl_file_rec->base_rec.id,
            xrdcl_counter_names[i], xrdcl_file_rec->counters[i],
            file_name, mnt_pt, fs_type);
    }

    for(i=0; i<XRDCL_F_NUM_INDICES; i++)
    {
        DARSHAN_F_COUNTER_PRINT(darshan_module_names[DARSHAN_XRDCL_MOD],
            xrdcl_file_rec->base_rec.rank, xrdcl_file_rec->base_rec.id,
            xrdcl_f_counter_names[i], xrdcl_file_rec->fcounters[i],
            file_name, mnt_pt, fs_type);
    }

    return;
}

static void darshan_log_print_xrdcl_description(int ver)
{
    printf("\n# description of XRDCL counters:\n");
    printf("#   XRDCL_OPENS,READS,WRITES,STATS,SYNCS,TRUNCATES: operation counts.\n");
    printf("#   XRDCL_PGREADS/PGWRITES/READVS/WRITEVS: subsets of READS/WRITES that used PgRead/PgWrite or iovec ReadV/WriteV.\n");
    printf("#   XRDCL_VECTOR_READS/WRITES: VectorRead/VectorWrite calls (not included in READS/WRITES).\n");
    printf("#   XRDCL_VECTOR_READ_SEGS/WRITE_SEGS: total chunks over all vector calls.\n");
    printf("#   XRDCL_VECTOR_READ_BYTES: bytes read by VectorRead (subset of XRDCL_BYTES_READ).\n");
    printf("#   XRDCL_REDIRECTED_OPENS: opens served by a different host:port than the URL named.\n");
    printf("#   XRDCL_SERVER_CHANGES: closes where error recovery had moved the file to another server.\n");
    printf("#   Record names are the URL of the server that served the open (after redirects).\n");
    printf("#   XRDCL_ERRORS: operations that completed with a non-OK status.\n");
    printf("#   XRDCL_ASYNC_OPS: operations issued through an async (ResponseHandler) overload.\n");
    printf("#   XRDCL_BYTES_*: total bytes read and written (vector chunks included).\n");
    printf("#   XRDCL_MAX_BYTE_*: highest offset read and written.\n");
    printf("#   XRDCL_CONSEC_*: reads/writes that began where the previous one ended (in completion order).\n");
    printf("#   XRDCL_SEQ_*: reads/writes at a higher offset than the previous one (in completion order).\n");
    printf("#   XRDCL_RW_SWITCHES: number of times access alternated between read and write.\n");
    printf("#   XRDCL_MAX_*_TIME_SIZE: size of the slowest read and write operations.\n");
    printf("#   XRDCL_SIZE_*_*: histogram of read and write access sizes (per vector chunk).\n");
    printf("#   XRDCL_ACCESS*_ACCESS: the four most common access sizes.\n");
    printf("#   XRDCL_ACCESS*_COUNT: count of the four most common access sizes.\n");
    printf("#   XRDCL_*_RANK: rank of the processes that were the fastest and slowest at I/O (for shared files).\n");
    printf("#   XRDCL_*_RANK_BYTES: bytes transferred by the fastest and slowest ranks (for shared files).\n");
    printf("#   XRDCL_F_*_START_TIMESTAMP: timestamp of first open/read/write/close.\n");
    printf("#   XRDCL_F_*_END_TIMESTAMP: timestamp of last open/read/write/close.\n");
    printf("#   XRDCL_F_READ/WRITE/META_TIME: cumulative time spent in read, write, or metadata operations.\n");
    printf("#   XRDCL_F_MAX_*_TIME: duration of the slowest read and write operations.\n");
    printf("#   XRDCL_F_*_RANK_TIME: fastest and slowest I/O time for a single rank (for shared files).\n");

    return;
}

static void darshan_log_print_xrdcl_file_diff(void *file_rec1, char *file_name1,
    void *file_rec2, char *file_name2)
{
    struct darshan_xrdcl_file *file1 = (struct darshan_xrdcl_file *)file_rec1;
    struct darshan_xrdcl_file *file2 = (struct darshan_xrdcl_file *)file_rec2;
    int i;

    /* NOTE: we assume that both input records are the same module format version */

    for(i=0; i<XRDCL_NUM_INDICES; i++)
    {
        if(!file2)
        {
            printf("- ");
            DARSHAN_D_COUNTER_PRINT(darshan_module_names[DARSHAN_XRDCL_MOD],
                file1->base_rec.rank, file1->base_rec.id, xrdcl_counter_names[i],
                file1->counters[i], file_name1, "", "");

        }
        else if(!file1)
        {
            printf("+ ");
            DARSHAN_D_COUNTER_PRINT(darshan_module_names[DARSHAN_XRDCL_MOD],
                file2->base_rec.rank, file2->base_rec.id, xrdcl_counter_names[i],
                file2->counters[i], file_name2, "", "");
        }
        else if(file1->counters[i] != file2->counters[i])
        {
            printf("- ");
            DARSHAN_D_COUNTER_PRINT(darshan_module_names[DARSHAN_XRDCL_MOD],
                file1->base_rec.rank, file1->base_rec.id, xrdcl_counter_names[i],
                file1->counters[i], file_name1, "", "");
            printf("+ ");
            DARSHAN_D_COUNTER_PRINT(darshan_module_names[DARSHAN_XRDCL_MOD],
                file2->base_rec.rank, file2->base_rec.id, xrdcl_counter_names[i],
                file2->counters[i], file_name2, "", "");
        }
    }

    for(i=0; i<XRDCL_F_NUM_INDICES; i++)
    {
        if(!file2)
        {
            printf("- ");
            DARSHAN_F_COUNTER_PRINT(darshan_module_names[DARSHAN_XRDCL_MOD],
                file1->base_rec.rank, file1->base_rec.id, xrdcl_f_counter_names[i],
                file1->fcounters[i], file_name1, "", "");

        }
        else if(!file1)
        {
            printf("+ ");
            DARSHAN_F_COUNTER_PRINT(darshan_module_names[DARSHAN_XRDCL_MOD],
                file2->base_rec.rank, file2->base_rec.id, xrdcl_f_counter_names[i],
                file2->fcounters[i], file_name2, "", "");
        }
        else if(file1->fcounters[i] != file2->fcounters[i])
        {
            printf("- ");
            DARSHAN_F_COUNTER_PRINT(darshan_module_names[DARSHAN_XRDCL_MOD],
                file1->base_rec.rank, file1->base_rec.id, xrdcl_f_counter_names[i],
                file1->fcounters[i], file_name1, "", "");
            printf("+ ");
            DARSHAN_F_COUNTER_PRINT(darshan_module_names[DARSHAN_XRDCL_MOD],
                file2->base_rec.rank, file2->base_rec.id, xrdcl_f_counter_names[i],
                file2->fcounters[i], file_name2, "", "");
        }
    }

    return;
}

static void darshan_log_agg_xrdcl_files(void *rec, void *agg_rec, int init_flag)
{
    struct darshan_xrdcl_file *xrdcl_rec = (struct darshan_xrdcl_file *)rec;
    struct darshan_xrdcl_file *agg_xrdcl_rec = (struct darshan_xrdcl_file *)agg_rec;
    int i, j, k;
    int total_count;
    int64_t tmp_val[4];
    int64_t tmp_cnt[4];
    int duplicate_mask[4] = {0};
    int tmp_ndx;
    int64_t xrdcl_fastest_rank, xrdcl_slowest_rank,
        xrdcl_fastest_bytes, xrdcl_slowest_bytes;
    double xrdcl_fastest_time, xrdcl_slowest_time;
    int shared_file_flag = 0;

    /* For the incoming record, we need to determine what values to use for
     * subsequent comparision against the aggregate record's fastest and
     * slowest fields. This is is complicated by the fact that shared file
     * records already have derived values, while unique file records do
     * not.  Handle both cases here so that this function can be generic.
     */
    if(xrdcl_rec->base_rec.rank == -1)
    {
        /* shared files should have pre-calculated fastest and slowest
         * counters */
        xrdcl_fastest_rank = xrdcl_rec->counters[XRDCL_FASTEST_RANK];
        xrdcl_slowest_rank = xrdcl_rec->counters[XRDCL_SLOWEST_RANK];
        xrdcl_fastest_bytes = xrdcl_rec->counters[XRDCL_FASTEST_RANK_BYTES];
        xrdcl_slowest_bytes = xrdcl_rec->counters[XRDCL_SLOWEST_RANK_BYTES];
        xrdcl_fastest_time = xrdcl_rec->fcounters[XRDCL_F_FASTEST_RANK_TIME];
        xrdcl_slowest_time = xrdcl_rec->fcounters[XRDCL_F_SLOWEST_RANK_TIME];
    }
    else
    {
        /* for non-shared files, derive bytes and time using data from this
         * rank
         */
        xrdcl_fastest_rank = xrdcl_rec->base_rec.rank;
        xrdcl_slowest_rank = xrdcl_fastest_rank;
        xrdcl_fastest_bytes = xrdcl_rec->counters[XRDCL_BYTES_READ] +
            xrdcl_rec->counters[XRDCL_BYTES_WRITTEN];
        xrdcl_slowest_bytes = xrdcl_fastest_bytes;
        xrdcl_fastest_time = xrdcl_rec->fcounters[XRDCL_F_READ_TIME] +
            xrdcl_rec->fcounters[XRDCL_F_WRITE_TIME] +
            xrdcl_rec->fcounters[XRDCL_F_META_TIME];
        xrdcl_slowest_time = xrdcl_fastest_time;
    }

    /* if this is our first record, store base id and rank */
    if(init_flag)
    {
        agg_xrdcl_rec->base_rec.rank = xrdcl_rec->base_rec.rank;
        agg_xrdcl_rec->base_rec.id = xrdcl_rec->base_rec.id;
    }

    /* so far do all of the records reference the same file? */
    if(agg_xrdcl_rec->base_rec.id == xrdcl_rec->base_rec.id)
        shared_file_flag = 1;
    else
        agg_xrdcl_rec->base_rec.id = 0;

    /* so far do all of the records reference the same rank? */
    if(agg_xrdcl_rec->base_rec.rank != xrdcl_rec->base_rec.rank)
        agg_xrdcl_rec->base_rec.rank = -1;

    for(i = 0; i < XRDCL_NUM_INDICES; i++)
    {
        switch(i)
        {
            case XRDCL_OPENS:
            case XRDCL_REDIRECTED_OPENS:
            case XRDCL_SERVER_CHANGES:
            case XRDCL_READS:
            case XRDCL_PGREADS:
            case XRDCL_READVS:
            case XRDCL_VECTOR_READS:
            case XRDCL_VECTOR_READ_SEGS:
            case XRDCL_VECTOR_READ_BYTES:
            case XRDCL_WRITES:
            case XRDCL_PGWRITES:
            case XRDCL_WRITEVS:
            case XRDCL_VECTOR_WRITES:
            case XRDCL_VECTOR_WRITE_SEGS:
            case XRDCL_STATS:
            case XRDCL_SYNCS:
            case XRDCL_TRUNCATES:
            case XRDCL_ERRORS:
            case XRDCL_ASYNC_OPS:
            case XRDCL_BYTES_READ:
            case XRDCL_BYTES_WRITTEN:
            case XRDCL_CONSEC_READS:
            case XRDCL_CONSEC_WRITES:
            case XRDCL_SEQ_READS:
            case XRDCL_SEQ_WRITES:
            case XRDCL_RW_SWITCHES:
            case XRDCL_SIZE_READ_0_100:
            case XRDCL_SIZE_READ_100_1K:
            case XRDCL_SIZE_READ_1K_10K:
            case XRDCL_SIZE_READ_10K_100K:
            case XRDCL_SIZE_READ_100K_1M:
            case XRDCL_SIZE_READ_1M_4M:
            case XRDCL_SIZE_READ_4M_10M:
            case XRDCL_SIZE_READ_10M_100M:
            case XRDCL_SIZE_READ_100M_1G:
            case XRDCL_SIZE_READ_1G_PLUS:
            case XRDCL_SIZE_WRITE_0_100:
            case XRDCL_SIZE_WRITE_100_1K:
            case XRDCL_SIZE_WRITE_1K_10K:
            case XRDCL_SIZE_WRITE_10K_100K:
            case XRDCL_SIZE_WRITE_100K_1M:
            case XRDCL_SIZE_WRITE_1M_4M:
            case XRDCL_SIZE_WRITE_4M_10M:
            case XRDCL_SIZE_WRITE_10M_100M:
            case XRDCL_SIZE_WRITE_100M_1G:
            case XRDCL_SIZE_WRITE_1G_PLUS:
                /* sum */
                agg_xrdcl_rec->counters[i] += xrdcl_rec->counters[i];
                if(agg_xrdcl_rec->counters[i] < 0) /* make sure invalid counters are -1 exactly */
                    agg_xrdcl_rec->counters[i] = -1;
                break;
            case XRDCL_MAX_BYTE_READ:
            case XRDCL_MAX_BYTE_WRITTEN:
                /* maximum */
                if(xrdcl_rec->counters[i] > agg_xrdcl_rec->counters[i])
                    agg_xrdcl_rec->counters[i] = xrdcl_rec->counters[i];
                break;
            case XRDCL_MAX_READ_TIME_SIZE:
            case XRDCL_MAX_WRITE_TIME_SIZE:
            case XRDCL_FASTEST_RANK:
            case XRDCL_FASTEST_RANK_BYTES:
            case XRDCL_SLOWEST_RANK:
            case XRDCL_SLOWEST_RANK_BYTES:
                /* these are set with the FP counters */
                break;
            case XRDCL_ACCESS1_ACCESS:
                /* increment common value counters */

                /* first, collapse duplicates */
                for(j = i; j < i + 4; j++)
                {
                    for(k = 0; k < 4; k++)
                    {
                        if(agg_xrdcl_rec->counters[i + k] == xrdcl_rec->counters[j])
                        {
                            agg_xrdcl_rec->counters[i + k + 4] += xrdcl_rec->counters[j + 4];
                            /* flag that we should ignore this one now */
                            duplicate_mask[j-i] = 1;
                        }
                    }
                }

                /* second, add new counters */
                for(j = i; j < i + 4; j++)
                {
                    /* skip any that were handled above already */
                    if(duplicate_mask[j-i])
                        continue;
                    tmp_ndx = 0;
                    memset(tmp_val, 0, 4 * sizeof(int64_t));
                    memset(tmp_cnt, 0, 4 * sizeof(int64_t));

                    if(xrdcl_rec->counters[j] == 0) break;
                    for(k = 0; k < 4; k++)
                    {
                        if(agg_xrdcl_rec->counters[i + k] == xrdcl_rec->counters[j])
                        {
                            total_count = agg_xrdcl_rec->counters[i + k + 4] +
                                xrdcl_rec->counters[j + 4];
                            break;
                        }
                    }
                    if(k == 4) total_count = xrdcl_rec->counters[j + 4];

                    for(k = 0; k < 4; k++)
                    {
                        if((agg_xrdcl_rec->counters[i + k + 4] > total_count) ||
                           ((agg_xrdcl_rec->counters[i + k + 4] == total_count) &&
                            (agg_xrdcl_rec->counters[i + k] > xrdcl_rec->counters[j])))
                        {
                            tmp_val[tmp_ndx] = agg_xrdcl_rec->counters[i + k];
                            tmp_cnt[tmp_ndx] = agg_xrdcl_rec->counters[i + k + 4];
                            tmp_ndx++;
                        }
                        else break;
                    }
                    if(tmp_ndx == 4) break;

                    tmp_val[tmp_ndx] = xrdcl_rec->counters[j];
                    tmp_cnt[tmp_ndx] = xrdcl_rec->counters[j + 4];
                    tmp_ndx++;

                    while(tmp_ndx != 4)
                    {
                        if(agg_xrdcl_rec->counters[i + k] != xrdcl_rec->counters[j])
                        {
                            tmp_val[tmp_ndx] = agg_xrdcl_rec->counters[i + k];
                            tmp_cnt[tmp_ndx] = agg_xrdcl_rec->counters[i + k + 4];
                            tmp_ndx++;
                        }
                        k++;
                    }
                    memcpy(&(agg_xrdcl_rec->counters[i]), tmp_val, 4 * sizeof(int64_t));
                    memcpy(&(agg_xrdcl_rec->counters[i + 4]), tmp_cnt, 4 * sizeof(int64_t));
                }
                break;
            case XRDCL_ACCESS2_ACCESS:
            case XRDCL_ACCESS3_ACCESS:
            case XRDCL_ACCESS4_ACCESS:
            case XRDCL_ACCESS1_COUNT:
            case XRDCL_ACCESS2_COUNT:
            case XRDCL_ACCESS3_COUNT:
            case XRDCL_ACCESS4_COUNT:
                /* these are set all at once with common counters above */
                break;
        }
    }

    for(i = 0; i < XRDCL_F_NUM_INDICES; i++)
    {
        switch(i)
        {
            case XRDCL_F_READ_TIME:
            case XRDCL_F_WRITE_TIME:
            case XRDCL_F_META_TIME:
                /* sum */
                agg_xrdcl_rec->fcounters[i] += xrdcl_rec->fcounters[i];
                break;
            case XRDCL_F_OPEN_START_TIMESTAMP:
            case XRDCL_F_READ_START_TIMESTAMP:
            case XRDCL_F_WRITE_START_TIMESTAMP:
            case XRDCL_F_CLOSE_START_TIMESTAMP:
                /* minimum non-zero */
                if((xrdcl_rec->fcounters[i] > 0)  &&
                    ((agg_xrdcl_rec->fcounters[i] == 0) ||
                    (xrdcl_rec->fcounters[i] < agg_xrdcl_rec->fcounters[i])))
                {
                    agg_xrdcl_rec->fcounters[i] = xrdcl_rec->fcounters[i];
                }
                break;
            case XRDCL_F_OPEN_END_TIMESTAMP:
            case XRDCL_F_READ_END_TIMESTAMP:
            case XRDCL_F_WRITE_END_TIMESTAMP:
            case XRDCL_F_CLOSE_END_TIMESTAMP:
                /* maximum */
                if(xrdcl_rec->fcounters[i] > agg_xrdcl_rec->fcounters[i])
                {
                    agg_xrdcl_rec->fcounters[i] = xrdcl_rec->fcounters[i];
                }
                break;
            case XRDCL_F_MAX_READ_TIME:
                if(xrdcl_rec->fcounters[i] > agg_xrdcl_rec->fcounters[i])
                {
                    agg_xrdcl_rec->fcounters[i] = xrdcl_rec->fcounters[i];
                    agg_xrdcl_rec->counters[XRDCL_MAX_READ_TIME_SIZE] =
                        xrdcl_rec->counters[XRDCL_MAX_READ_TIME_SIZE];
                }
                break;
            case XRDCL_F_MAX_WRITE_TIME:
                if(xrdcl_rec->fcounters[i] > agg_xrdcl_rec->fcounters[i])
                {
                    agg_xrdcl_rec->fcounters[i] = xrdcl_rec->fcounters[i];
                    agg_xrdcl_rec->counters[XRDCL_MAX_WRITE_TIME_SIZE] =
                        xrdcl_rec->counters[XRDCL_MAX_WRITE_TIME_SIZE];
                }
                break;
            case XRDCL_F_FASTEST_RANK_TIME:

                if(!shared_file_flag)
                {
                    /* The fastest counters are only valid under these
                     * conditions when aggregating records that all refer to
                     * the same file.
                     */
                    agg_xrdcl_rec->counters[XRDCL_FASTEST_RANK] = -1;
                    agg_xrdcl_rec->counters[XRDCL_FASTEST_RANK_BYTES] = -1;
                    agg_xrdcl_rec->fcounters[XRDCL_F_FASTEST_RANK_TIME] = 0.0;
                    break;
                }
                if (init_flag ||
                    xrdcl_fastest_time < agg_xrdcl_rec->fcounters[XRDCL_F_FASTEST_RANK_TIME]) {
                    /* The incoming record wins if a) this is the first
                     * record we are aggregating or b) it is the fastest
                     * record we have seen so far.
                     */
                    agg_xrdcl_rec->counters[XRDCL_FASTEST_RANK]
                        = xrdcl_fastest_rank;
                    agg_xrdcl_rec->counters[XRDCL_FASTEST_RANK_BYTES]
                        = xrdcl_fastest_bytes;
                    agg_xrdcl_rec->fcounters[XRDCL_F_FASTEST_RANK_TIME]
                        = xrdcl_fastest_time;
                }
                break;
            case XRDCL_F_SLOWEST_RANK_TIME:
                if(!shared_file_flag)
                {
                    /* The slowest counters are only valid under these
                     * conditions when aggregating records that all refer to
                     * the same file.
                     */
                    agg_xrdcl_rec->counters[XRDCL_SLOWEST_RANK] = -1;
                    agg_xrdcl_rec->counters[XRDCL_SLOWEST_RANK_BYTES] = -1;
                    agg_xrdcl_rec->fcounters[XRDCL_F_SLOWEST_RANK_TIME] = 0.0;
                    break;
                }
                if (init_flag ||
                    xrdcl_slowest_time > agg_xrdcl_rec->fcounters[XRDCL_F_SLOWEST_RANK_TIME]) {
                    /* The incoming record wins if a) this is the first
                     * record we are aggregating or b) it is the slowest
                     * record we have seen so far.
                     */
                    agg_xrdcl_rec->counters[XRDCL_SLOWEST_RANK]
                        = xrdcl_slowest_rank;
                    agg_xrdcl_rec->counters[XRDCL_SLOWEST_RANK_BYTES]
                        = xrdcl_slowest_bytes;
                    agg_xrdcl_rec->fcounters[XRDCL_F_SLOWEST_RANK_TIME]
                        = xrdcl_slowest_time;
                }
                break;
        }
    }

    return;
}

/*
 * Local variables:
 *  c-indent-level: 4
 *  c-basic-offset: 4
 * End:
 *
 * vim: ts=8 sts=4 sw=4 expandtab
 */
