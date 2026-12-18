/*
 * Copyright (C) 2016 Intel Corporation.
 * See COPYRIGHT notice in top-level directory.
 *
 */

#ifdef HAVE_CONFIG_H
# include "darshan-util-config.h"
#endif

#define _GNU_SOURCE
#include <stdio.h>
#include <string.h>
#include <assert.h>
#include <stdlib.h>
#include <unistd.h>
#include <inttypes.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <errno.h>

#include "darshan-logutils.h"

static int dxt_log_get_posix_file(darshan_fd fd, void** dxt_posix_buf_p);
static int dxt_log_put_posix_file(darshan_fd fd, void* dxt_posix_buf);

static int dxt_log_get_mpiio_file(darshan_fd fd, void** dxt_mpiio_buf_p);
static int dxt_log_put_mpiio_file(darshan_fd fd, void* dxt_mpiio_buf);

static int dxt_log_get_xrdcl_file(darshan_fd fd, void** dxt_xrdcl_buf_p);
static int dxt_log_put_xrdcl_file(darshan_fd fd, void* dxt_xrdcl_buf);
static void dxt_log_print_noop(void *file_rec,
            char *file_name, char *mnt_pt, char *fs_type)
{
}

static void dxt_log_print_posix_file_darshan(void *file_rec,
            char *file_name, char *mnt_pt, char *fs_type);
static void dxt_log_print_mpiio_file_darshan(void *file_rec,
            char *file_name, char *mnt_pt, char *fs_type);

static void dxt_swap_file_record(struct dxt_file_record *file_rec);
static void dxt_swap_file_record(struct dxt_file_record *file_rec);

struct darshan_mod_logutil_funcs dxt_posix_logutils =
{
    .log_get_record = &dxt_log_get_posix_file,
    .log_put_record = &dxt_log_put_posix_file,
    .log_print_record = &dxt_log_print_posix_file_darshan,
    .log_print_description = NULL,
    .log_print_diff = NULL,
    .log_agg_records = NULL,
};

struct darshan_mod_logutil_funcs dxt_mpiio_logutils =
{
    .log_get_record = &dxt_log_get_mpiio_file,
    .log_put_record = &dxt_log_put_mpiio_file,
    .log_print_record = &dxt_log_print_mpiio_file_darshan,
    .log_print_description = NULL,
    .log_print_diff = NULL,
    .log_agg_records = NULL,
};

struct darshan_mod_logutil_funcs dxt_xrdcl_logutils =
{
    .log_get_record = &dxt_log_get_xrdcl_file,
    .log_put_record = &dxt_log_put_xrdcl_file,
    .log_print_record = &dxt_log_print_noop,
    .log_print_description = NULL,
    .log_print_diff = NULL,
    .log_agg_records = NULL,
};

static void dxt_swap_file_record(struct dxt_file_record *file_rec)
{
    DARSHAN_BSWAP64(&file_rec->base_rec.id);
    DARSHAN_BSWAP64(&file_rec->base_rec.rank);
    DARSHAN_BSWAP64(&file_rec->shared_record);
    DARSHAN_BSWAP64(&file_rec->write_count);
    DARSHAN_BSWAP64(&file_rec->read_count);
}

static void dxt_swap_segments(struct dxt_file_record *file_rec)
{
    int i;
    segment_info *tmp_seg;

    tmp_seg = (segment_info *)((char *)file_rec + sizeof(struct dxt_file_record));
    for(i = 0; i < (file_rec->write_count + file_rec->read_count); i++)
    {
        DARSHAN_BSWAP64(&tmp_seg->offset);
        DARSHAN_BSWAP64(&tmp_seg->length);
        DARSHAN_BSWAP64(&tmp_seg->start_time);
        DARSHAN_BSWAP64(&tmp_seg->end_time);
        tmp_seg++;
    }
}

static int dxt_log_get_posix_file(darshan_fd fd, void** dxt_posix_buf_p)
{
    struct dxt_file_record *rec = *((struct dxt_file_record **)dxt_posix_buf_p);
    struct dxt_file_record tmp_rec;
    int ret;
    size_t rw_count;

    if(fd->mod_map[DXT_POSIX_MOD].len == 0)
        return(0);

    if(fd->mod_ver[DXT_POSIX_MOD] == 0 ||
        fd->mod_ver[DXT_POSIX_MOD] > DXT_POSIX_VER)
    {
        fprintf(stderr, "Error: Invalid DXT POSIX module version number (got %d)\n",
            fd->mod_ver[DXT_POSIX_MOD]);
        return(-1);
    }

    ret = darshan_log_get_mod(fd, DXT_POSIX_MOD, &tmp_rec,
                sizeof(struct dxt_file_record));
    if(ret < 0)
        return (-1);
    else if(ret < sizeof(struct dxt_file_record))
        return (0);

    if (fd->swap_flag)
    {
        /* swap bytes if necessary */
        dxt_swap_file_record(&tmp_rec);
    }

    rw_count = tmp_rec.write_count + tmp_rec.read_count;

    if (*dxt_posix_buf_p == NULL)
    {
        rec = malloc(sizeof(struct dxt_file_record) + rw_count * sizeof(segment_info));
        if (!rec)
            return(-1);
    }

    /* copy over the metadta of dxt_file_record */
    memcpy(rec, &tmp_rec, sizeof(struct dxt_file_record));

    if (rw_count > 0)
    {
        char *buf;
        int64_t io_trace_size;

        /* Check POSIX DXT format version. When > 1, segment_info contains an additional pthread ID */
        if (fd->mod_ver[DXT_POSIX_MOD] == 1) {
            io_trace_size = rw_count * (sizeof(segment_info) - sizeof(unsigned long));
            buf = (char*) malloc(io_trace_size);
            if (!buf) return(-1);
        }
        else {
            io_trace_size = rw_count * sizeof(segment_info);
            buf = (char *)rec + sizeof(struct dxt_file_record);
        }

        ret = darshan_log_get_mod(fd, DXT_POSIX_MOD, buf, io_trace_size);
        if (ret < io_trace_size)
            ret = -1;
        else
        {
            if (fd->mod_ver[DXT_POSIX_MOD] == 1) {
                /* copy record data over to rec */
                size_t j;
                char *src = buf;
                char *dest = (char *)rec + sizeof(struct dxt_file_record);
                size_t rec_size = sizeof(segment_info) - sizeof(unsigned long);
                for (j=0; j<rw_count; j++) {
                    memcpy(dest, src, rec_size);
                    src += rec_size;
                    dest += sizeof(segment_info);
                }
            }

            ret = 1;
            if(fd->swap_flag)
            {
                /* byte swap trace data if necessary */
                dxt_swap_segments(rec);
            }
        }

        if (fd->mod_ver[DXT_POSIX_MOD] == 1)
            free(buf);
    }
    else
    {
        ret = 1;
    }

    if(*dxt_posix_buf_p == NULL)
    {
        if(ret == 1)
            *dxt_posix_buf_p = rec;
        else
            free(rec);
    }

    return(ret);
}

static int dxt_log_get_mpiio_file(darshan_fd fd, void** dxt_mpiio_buf_p)
{
    struct dxt_file_record *rec = *((struct dxt_file_record **)dxt_mpiio_buf_p);
    struct dxt_file_record tmp_rec;
    int i;
    int ret;
    size_t rw_count;

    if(fd->mod_map[DXT_MPIIO_MOD].len == 0)
        return(0);

    if(fd->mod_ver[DXT_MPIIO_MOD] == 0 ||
        fd->mod_ver[DXT_MPIIO_MOD] > DXT_MPIIO_VER)
    {
        fprintf(stderr, "Error: Invalid DXT MPIIO module version number (got %d)\n",
            fd->mod_ver[DXT_MPIIO_MOD]);
        return(-1);
    }

    ret = darshan_log_get_mod(fd, DXT_MPIIO_MOD, &tmp_rec,
                sizeof(struct dxt_file_record));
    if(ret < 0)
        return (-1);
    else if(ret < sizeof(struct dxt_file_record))
        return (0);

    if (fd->swap_flag)
    {
        /* swap bytes if necessary */
        dxt_swap_file_record(&tmp_rec);
    }

    rw_count = tmp_rec.write_count + tmp_rec.read_count;

    if (*dxt_mpiio_buf_p == NULL)
    {
        rec = malloc(sizeof(struct dxt_file_record) + rw_count * sizeof(segment_info));
        if (!rec)
            return(-1);
    }

    /* copy over the metadta of dxt_file_record */
    memcpy(rec, &tmp_rec, sizeof(struct dxt_file_record));

    if (rw_count > 0)
    {
        char *buf;
        int64_t io_trace_size;

        /* Check MPIIO DXT format version. When > 2, segment_info contains an additional pthread ID */
        if (fd->mod_ver[DXT_MPIIO_MOD] < 3) {
            io_trace_size = rw_count * (sizeof(segment_info) - sizeof(unsigned long));
            buf = (char*) malloc(io_trace_size);
            if (!buf) return(-1);
        }
        else {
            io_trace_size = rw_count * sizeof(segment_info);
            buf = (char *)rec + sizeof(struct dxt_file_record);
        }

        ret = darshan_log_get_mod(fd, DXT_MPIIO_MOD, buf, io_trace_size);
        if (ret < io_trace_size)
            ret = -1;
        else
        {
            if (fd->mod_ver[DXT_MPIIO_MOD] < 3) {
                /* copy record data over to rec */
                size_t j;
                char *src = buf;
                char *dest = (char *)rec + sizeof(struct dxt_file_record);
                size_t rec_size = sizeof(segment_info) - sizeof(unsigned long);
                for (j=0; j<rw_count; j++) {
                    memcpy(dest, src, rec_size);
                    src += rec_size;
                    dest += sizeof(segment_info);
                }
            }

            ret = 1;
            if(fd->swap_flag)
            {
                /* byte swap trace data if necessary */
                dxt_swap_segments(rec);
            }

            if(fd->mod_ver[DXT_MPIIO_MOD] == 1)
            {
                /* make sure to indicate offsets are invalid in version 1 */
                segment_info *tmp_p = (segment_info*)((char *)rec + sizeof(struct dxt_file_record));
                for(i = 0; i < rw_count; i++)
                {
                    tmp_p[i].offset = -1;
                }
            }
        }

        if (fd->mod_ver[DXT_MPIIO_MOD] < 3)
            free(buf);
    }
    else
    {
        ret = 1;
    }

    if(*dxt_mpiio_buf_p == NULL)
    {
        if(ret == 1)
            *dxt_mpiio_buf_p = rec;
        else
            free(rec);
    }

    return(ret);
}

static int dxt_log_put_posix_file(darshan_fd fd, void* dxt_posix_buf)
{
    struct dxt_file_record *file_rec =
                (struct dxt_file_record *)dxt_posix_buf;
    int rec_size = sizeof(struct dxt_file_record) + (sizeof(segment_info) * 
        (file_rec->write_count + file_rec->read_count));
    int ret;

    ret = darshan_log_put_mod(fd, DXT_POSIX_MOD, file_rec,
                rec_size, DXT_POSIX_VER);
    if(ret < 0)
        return(-1);

    return(0);
}

static int dxt_log_put_mpiio_file(darshan_fd fd, void* dxt_mpiio_buf)
{
    struct dxt_file_record *file_rec =
                (struct dxt_file_record *)dxt_mpiio_buf;
    int rec_size = sizeof(struct dxt_file_record) + (sizeof(segment_info) * 
        (file_rec->write_count + file_rec->read_count));
    int ret;

    ret = darshan_log_put_mod(fd, DXT_MPIIO_MOD, file_rec,
                rec_size, DXT_MPIIO_VER);
    if(ret < 0)
        return(-1);

    return(0);
}

/* DXT_XRDCL has only ever had one format version, which already includes
 * the pthread id in segment_info, so no legacy conversion is needed here.
 */
static int dxt_log_get_xrdcl_file(darshan_fd fd, void** dxt_xrdcl_buf_p)
{
    struct dxt_file_record *rec = *((struct dxt_file_record **)dxt_xrdcl_buf_p);
    struct dxt_file_record tmp_rec;
    int64_t io_trace_size;
    size_t rw_count;
    int ret;

    if(fd->mod_map[DXT_XRDCL_MOD].len == 0)
        return(0);

    if(fd->mod_ver[DXT_XRDCL_MOD] == 0 ||
        fd->mod_ver[DXT_XRDCL_MOD] > DXT_XRDCL_VER)
    {
        fprintf(stderr, "Error: Invalid DXT XRDCL module version number (got %d)\n",
            fd->mod_ver[DXT_XRDCL_MOD]);
        return(-1);
    }

    ret = darshan_log_get_mod(fd, DXT_XRDCL_MOD, &tmp_rec,
                sizeof(struct dxt_file_record));
    if(ret < 0)
        return(-1);
    else if(ret < sizeof(struct dxt_file_record))
        return(0);

    if(fd->swap_flag)
        dxt_swap_file_record(&tmp_rec);

    rw_count = tmp_rec.write_count + tmp_rec.read_count;

    if(*dxt_xrdcl_buf_p == NULL)
    {
        rec = malloc(sizeof(struct dxt_file_record) + rw_count * sizeof(segment_info));
        if(!rec)
            return(-1);
    }
    memcpy(rec, &tmp_rec, sizeof(struct dxt_file_record));

    ret = 1;
    if(rw_count > 0)
    {
        io_trace_size = rw_count * sizeof(segment_info);
        if(darshan_log_get_mod(fd, DXT_XRDCL_MOD,
                (char *)rec + sizeof(struct dxt_file_record),
                io_trace_size) < io_trace_size)
            ret = -1;
        else if(fd->swap_flag)
            dxt_swap_segments(rec);
    }

    if(*dxt_xrdcl_buf_p == NULL)
    {
        if(ret == 1)
            *dxt_xrdcl_buf_p = rec;
        else
            free(rec);
    }

    return(ret);
}

static int dxt_log_put_xrdcl_file(darshan_fd fd, void* dxt_xrdcl_buf)
{
    struct dxt_file_record *file_rec =
                (struct dxt_file_record *)dxt_xrdcl_buf;
    int rec_size = sizeof(struct dxt_file_record) + (sizeof(segment_info) *
        (file_rec->write_count + file_rec->read_count));

    if(darshan_log_put_mod(fd, DXT_XRDCL_MOD, file_rec,
            rec_size, DXT_XRDCL_VER) < 0)
        return(-1);

    return(0);
}

static void dxt_log_print_posix_file_darshan(void *file_rec, char *file_name,
    char *mnt_pt, char *fs_type)
{
}

static void dxt_log_print_mpiio_file_darshan(void *file_rec, char *file_name,
    char *mnt_pt, char *fs_type)
{
}

static int ulong_comp(const void *p1, const void *p2)
{
    if (*((unsigned long *)p1) > *((unsigned long *)p2))
        return (1);
    if (*((unsigned long *)p1) < *((unsigned long *)p2))
        return (-1);
    return (0);
}

/* Count the total number of unique threads. */
static int count_nthreads(segment_info *io_trace, int nelems)
{
    int i, nthreads = 0;
    unsigned long *ids;

    if (nelems == 0) return 0;

    ids = (unsigned long*) malloc(sizeof(unsigned long) * nelems);

    /* First collect thread IDs */
    for (i=0; i<nelems; i++) ids[i] = io_trace[i].pthread_id;

    qsort(ids, nelems, sizeof(unsigned long), ulong_comp);

    /* remove duplicated numbers in ids[] */
    for (nthreads=0,i=1; i<nelems; i++)
        if (ids[i] > ids[nthreads]) ids[++nthreads] = ids[i];

    nthreads++;
    /* Now nthreads is the total number of unique threads */

    free(ids);

    return nthreads;
}

void dxt_log_print_posix_file(void *posix_file_rec, char *file_name,
    char *mnt_pt, char *fs_type, struct lustre_record_ref *lustre_rec_ref, uint32_t *mod_ver)
{
    struct dxt_file_record *file_rec =
                (struct dxt_file_record *)posix_file_rec;
    int64_t offset;
    int64_t length;
    double start_time;
    double end_time;
    int i, j;

    darshan_record_id f_id = file_rec->base_rec.id;
    int64_t rank = file_rec->base_rec.rank;
    char *hostname = file_rec->hostname;

    int64_t write_count = file_rec->write_count;
    int64_t read_count = file_rec->read_count;
    segment_info *io_trace = (segment_info *)
        ((char *)file_rec + sizeof(struct dxt_file_record));

    /* Lustre File System */
    struct darshan_lustre_record *rec;
    int lustreFS = 0;
    int64_t stripe_size;
    int64_t stripe_count;
    int64_t cur_file_offset, comp_file_offset;
    int print_count;
    int ost_idx;
    int cur_ost_offset;
    
    if (lustre_rec_ref) {
        lustreFS = 1;
    }

    /* Find the total number of unique threads */
    int nthreads = 1;
    if (mod_ver[DXT_POSIX_MOD] > 1 && write_count + read_count > 0)
        nthreads = count_nthreads(io_trace, write_count + read_count);

    printf("\n# DXT, file_id: %" PRIu64 ", file_name: %s\n", f_id, file_name);
    printf("# DXT, rank: %" PRId64 ", hostname: %s\n", rank, hostname);
    printf("# DXT, number of threads: %d\n", nthreads);
    printf("# DXT, write_count: %" PRId64 ", read_count: %" PRId64 "\n",
                write_count, read_count);

    printf("# DXT, mnt_pt: %s, fs_type: %s\n", mnt_pt, fs_type);
    if (lustreFS) {
        rec = lustre_rec_ref->rec;

        struct darshan_lustre_component *comp;
        printf("# DXT, Lustre stripe components:\n");
        ost_idx = 0;
        for (i = 0; i < rec->num_comps; i++) {
            comp = &rec->comps[i];
            printf("#\t[Component %d] stripe_ext: %" PRId64 " - ", i+1, comp->counters[LUSTRE_COMP_EXT_START]);
            if (comp->counters[LUSTRE_COMP_EXT_END] == -1)
                printf("EOF, ");
            else
                printf("%" PRId64 ", ", comp->counters[LUSTRE_COMP_EXT_END]);
            printf("stripe_size: %" PRId64 ", ", comp->counters[LUSTRE_COMP_STRIPE_SIZE]);
            printf("stripe_count: %" PRId64 ", ", comp->counters[LUSTRE_COMP_STRIPE_COUNT]);
            printf("OSTs:");
            for (j = 0; j < comp->counters[LUSTRE_COMP_STRIPE_COUNT]; j++, ost_idx++) {
                printf(" %" PRId64, (rec->ost_ids)[ost_idx]);
            }
            printf("\n");
        }
    }

    /* Print header */
    printf("# Module    Rank  Wt/Rd  Segment          Offset          Length    Start(s)      End(s)");

    if (lustreFS) {
        printf("   [OST]");
    }
    printf("   Pthread-ID\n");

    /* Print IO Traces information */
    for (i = 0; i < write_count; i++) {
        offset = io_trace[i].offset;
        length = io_trace[i].length;
        start_time = io_trace[i].start_time;
        end_time = io_trace[i].end_time;

        printf("%8s%8" PRId64 "%7s%9d%16" PRId64 "%16" PRId64 "%12.4f%12.4f  ", "X_POSIX", rank, "write", i, offset, length, start_time, end_time);

        if (lustreFS) {
            cur_file_offset = offset;
            cur_ost_offset = 0;
            print_count = 0;
            for (j = 0; j < rec->num_comps; j++) {
                stripe_size = rec->comps[j].counters[LUSTRE_COMP_STRIPE_SIZE];
                stripe_count = rec->comps[j].counters[LUSTRE_COMP_STRIPE_COUNT];
                if (stripe_count == 0)
                    continue; // i.e., data-on-metatdata layout
                if ((cur_file_offset >= rec->comps[j].counters[LUSTRE_COMP_EXT_START]) &&
                    ((cur_file_offset < rec->comps[j].counters[LUSTRE_COMP_EXT_END]) ||
                     (rec->comps[j].counters[LUSTRE_COMP_EXT_END] == -1))) {
                    comp_file_offset = cur_file_offset - rec->comps[j].counters[LUSTRE_COMP_EXT_START];
                    ost_idx = (comp_file_offset / stripe_size) % stripe_count;
                    while ((cur_file_offset < offset + length) &&
                            ((cur_file_offset < rec->comps[j].counters[LUSTRE_COMP_EXT_END]) ||
                             (rec->comps[j].counters[LUSTRE_COMP_EXT_END] == -1))) {
                        printf(" [%" PRId64 "]", (rec->ost_ids)[cur_ost_offset+ost_idx]);
                        ost_idx = (ost_idx == stripe_count - 1) ? 0 : ost_idx + 1;
                        comp_file_offset = (comp_file_offset / stripe_size + 1) * stripe_size;
                        cur_file_offset = rec->comps[j].counters[LUSTRE_COMP_EXT_START] + comp_file_offset;

                        print_count++;
                        if (print_count >= stripe_count) {
                            cur_file_offset = rec->comps[j].counters[LUSTRE_COMP_EXT_END];
                            if (cur_file_offset == -1)
                                cur_file_offset = offset + length;
                            break;
                        }
                    }
                }
                cur_ost_offset += stripe_count;
            }
            if (rec->num_comps) printf("  ");
        }
        if (mod_ver[DXT_POSIX_MOD] == 1)
            printf(" N/A\n");
        else
            printf(" %4lu\n", io_trace[i].pthread_id);
    }

    for (i = write_count; i < write_count + read_count; i++) {
        offset = io_trace[i].offset;
        length = io_trace[i].length;
        start_time = io_trace[i].start_time;
        end_time = io_trace[i].end_time;

        printf("%8s%8" PRId64 "%7s%9d%16" PRId64 "%16" PRId64 "%12.4f%12.4f  ", "X_POSIX", rank, "read", (int)(i - write_count), offset, length, start_time, end_time);

        if (lustreFS) {
            cur_file_offset = offset;
            cur_ost_offset = 0;
            print_count = 0;
            for (j = 0; j < rec->num_comps; j++) {
                stripe_size = rec->comps[j].counters[LUSTRE_COMP_STRIPE_SIZE];
                stripe_count = rec->comps[j].counters[LUSTRE_COMP_STRIPE_COUNT];
                if (stripe_count == 0)
                    continue; // i.e., data-on-metatdata layout
                if ((cur_file_offset >= rec->comps[j].counters[LUSTRE_COMP_EXT_START]) &&
                    ((cur_file_offset < rec->comps[j].counters[LUSTRE_COMP_EXT_END]) ||
                     (rec->comps[j].counters[LUSTRE_COMP_EXT_END] == -1))) {
                    comp_file_offset = cur_file_offset - rec->comps[j].counters[LUSTRE_COMP_EXT_START];
                    ost_idx = (comp_file_offset / stripe_size) % stripe_count;
                    while ((cur_file_offset < offset + length) &&
                            ((cur_file_offset < rec->comps[j].counters[LUSTRE_COMP_EXT_END]) ||
                             (rec->comps[j].counters[LUSTRE_COMP_EXT_END] == -1))) {
                        printf(" [%" PRId64 "]", (rec->ost_ids)[cur_ost_offset+ost_idx]);
                        ost_idx = (ost_idx == stripe_count - 1) ? 0 : ost_idx + 1;
                        comp_file_offset = (comp_file_offset / stripe_size + 1) * stripe_size;
                        cur_file_offset = rec->comps[j].counters[LUSTRE_COMP_EXT_START] + comp_file_offset;

                        print_count++;
                        if (print_count >= stripe_count) {
                            cur_file_offset = rec->comps[j].counters[LUSTRE_COMP_EXT_END];
                            if (cur_file_offset == -1)
                                cur_file_offset = offset + length;
                            break;
                        }
                    }
                }
                cur_ost_offset += stripe_count;
            }
            if (rec->num_comps) printf("  ");
        }

        if (mod_ver[DXT_POSIX_MOD] == 1)
            printf(" N/A\n");
        else
            printf(" %4lu\n", io_trace[i].pthread_id);
    }
    return;
}

void dxt_log_print_mpiio_file(void *mpiio_file_rec, char *file_name,
    char *mnt_pt, char *fs_type, uint32_t *mod_ver)
{
    struct dxt_file_record *file_rec =
                (struct dxt_file_record *)mpiio_file_rec;

    int64_t length;
    int64_t offset;
    double start_time;
    double end_time;
    int i;

    darshan_record_id f_id = file_rec->base_rec.id;
    int64_t rank = file_rec->base_rec.rank;
    char *hostname = file_rec->hostname;

    int64_t write_count = file_rec->write_count;
    int64_t read_count = file_rec->read_count;

    segment_info *io_trace = (segment_info *)
        ((char *)file_rec + sizeof(struct dxt_file_record));

    /* Find the total number of unique threads */
    int nthreads = 1;
    if (mod_ver[DXT_MPIIO_MOD] > 2 && write_count + read_count > 0)
        nthreads = count_nthreads(io_trace, write_count + read_count);

    printf("\n# DXT, file_id: %" PRIu64 ", file_name: %s\n", f_id, file_name);
    printf("# DXT, rank: %" PRId64 ", hostname: %s\n", rank, hostname);
    printf("# DXT, number of threads: %d\n", nthreads);
    printf("# DXT, write_count: %" PRId64 ", read_count: %" PRId64 "\n",
                write_count, read_count);

    printf("# DXT, mnt_pt: %s, fs_type: %s\n", mnt_pt, fs_type);

    /* Print header */
    printf("# Module    Rank  Wt/Rd  Segment          Offset          Length    Start(s)      End(s)   Pthread-ID\n");

    /* Print IO Traces information */
    for (i = 0; i < write_count; i++) {
        offset = io_trace[i].offset;
        length = io_trace[i].length;
        start_time = io_trace[i].start_time;
        end_time = io_trace[i].end_time;

        printf("%8s%8" PRId64 "%7s%9d%16" PRId64 "%16" PRId64 "%12.4f%12.4f  ", "X_MPIIO", rank, "write", i, offset, length, start_time, end_time);

        if (mod_ver[DXT_MPIIO_MOD] <= 2)
            printf(" N/A\n");
        else
            printf(" %4lu\n", io_trace[i].pthread_id);
    }

    for (i = write_count; i < write_count + read_count; i++) {
        offset = io_trace[i].offset;
        length = io_trace[i].length;
        start_time = io_trace[i].start_time;
        end_time = io_trace[i].end_time;

        printf("%8s%8" PRId64 "%7s%9d%16" PRId64 "%16" PRId64 "%12.4f%12.4f  ", "X_MPIIO", rank, "read", (int)(i - write_count), offset, length, start_time, end_time);

        if (mod_ver[DXT_MPIIO_MOD] <= 2)
            printf(" N/A\n");
        else
            printf(" %4lu\n", io_trace[i].pthread_id);
    }

    return;
}

void dxt_log_print_xrdcl_file(void *xrdcl_file_rec, char *file_name,
    char *mnt_pt, char *fs_type, uint32_t *mod_ver)
{
    struct dxt_file_record *file_rec =
                (struct dxt_file_record *)xrdcl_file_rec;
    int64_t write_count = file_rec->write_count;
    int64_t read_count = file_rec->read_count;
    segment_info *io_trace = (segment_info *)
        ((char *)file_rec + sizeof(struct dxt_file_record));
    int64_t rank = file_rec->base_rec.rank;
    int nthreads = 1;
    int64_t i;

    if(write_count + read_count > 0)
        nthreads = count_nthreads(io_trace, write_count + read_count);

    printf("\n# DXT, file_id: %" PRIu64 ", file_name: %s\n",
        file_rec->base_rec.id, file_name);
    printf("# DXT, rank: %" PRId64 ", hostname: %s\n", rank, file_rec->hostname);
    printf("# DXT, number of threads: %d\n", nthreads);
    printf("# DXT, write_count: %" PRId64 ", read_count: %" PRId64 "\n",
                write_count, read_count);
    printf("# DXT, mnt_pt: %s, fs_type: %s\n", mnt_pt, fs_type);
    printf("# Module    Rank  Wt/Rd  Segment          Offset          Length    Start(s)      End(s)   Pthread-ID\n");

    for(i = 0; i < write_count + read_count; i++)
    {
        int is_write = (i < write_count);
        printf("%8s%8" PRId64 "%7s%9" PRId64 "%16" PRId64 "%16" PRId64 "%12.4f%12.4f   %4lu\n",
            "X_XRDCL", rank, is_write ? "write" : "read",
            is_write ? i : i - write_count,
            io_trace[i].offset, io_trace[i].length,
            io_trace[i].start_time, io_trace[i].end_time,
            io_trace[i].pthread_id);
    }
}

/*
 * Local variables:
 *  c-indent-level: 4
 *  c-basic-offset: 4
 * End:
 *
 * vim: ts=8 sts=4 sw=4 expandtab
 */
