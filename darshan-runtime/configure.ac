dnl **************************************************************
dnl DARSHAN AUTOCONF SCRIPT
dnl
dnl Process this file with autoconf to produce a configure script.
dnl You may need to use autoheader as well if changing any DEFINEs

AC_PREREQ([2.69])
AC_INIT([Darshan Runtime], m4_normalize(m4_include([../darshan.version])),
        [darshan-users@lists.mcs.anl.gov],
        [darshan-runtime],[https://www.mcs.anl.gov/research/projects/darshan])
AC_CONFIG_HEADERS(darshan-runtime-config.h)
AH_TOP([/*
 * Copyright (C) 2015 University of Chicago.
 * See COPYRIGHT notice in top-level directory.
 *
 */
])
AC_CONFIG_SRCDIR([lib/darshan.h])
AC_CONFIG_AUX_DIR(../maint/scripts)
AC_CONFIG_MACRO_DIRS([../maint/config])

AM_INIT_AUTOMAKE([1.13 foreign tar-pax])
AM_SILENT_RULES([yes])
AM_MAINTAINER_MODE([enable])

AC_ARG_ENABLE([darshan-runtime],
   [AS_HELP_STRING([--disable-darshan-runtime],
                   [Build without Darshan runtime libraries])],
   [enable_darshan_runtime=${enableval}], [enable_darshan_runtime=yes]
)

dnl Check for MPI
AC_ARG_WITH([mpi],
   [AS_HELP_STRING([--without-mpi], [Build without support for MPI])],
   [], [with_mpi=check]
)

# if CC is set and MPI requested, ensure CC can compile MPI programs
# if CC is not set and MPI requested, find an MPI compiler to use
# if CC is not set and MPI is not requested, find a C compiler to use
AX_PROG_CC_MPI([test x"$with_mpi" != xno], [use_mpi=yes], [use_mpi=no])

if test "x$use_mpi" = xno ; then
   if test "x$with_mpi" = xyes ; then
      AC_MSG_ERROR([CC doesn't appear to be a valid MPI compiler and MPI support was requested. See INSTALL document or try adding CC=mpicc to your configure command line.])
    fi
   ENABLE_MPI=no
else
   ENABLE_MPI=yes
   AC_DEFINE([HAVE_MPI], [], [Define if build is MPI-enabled])
fi

# LT_INIT must be called after CC has been set
LT_INIT([disable-static])

# Note that the "disable-static" option to LT_INIT is intentional.  The
# darshan-runtime package generally installs both dynamic and static
# libraries to accomodate whatever linking method is used by the application
# to be instrumented.  The dynamic library is built using libtool, while the
# static library is built with explicit rules that specify different
# options. The following logic is a safety check to make sure that
# the user did not configure with --enable-static; that option would cause
# libtool to build a duplicate/conflicting static library.
if test "x$enable_static" = xyes ; then
    AC_MSG_ERROR([please do not use the --enable-static or --disable-shared options to override darshan-runtime library settings. Static libraries are already built by default; see Darshan documentation for details.])
fi

if test "x$enable_darshan_runtime" = xyes ; then

   dnl check for GCC compiler support
   AC_ARG_WITH([gcc],
      [AS_HELP_STRING([--without-gcc],
                      [Build without a GCC-compatible compiler])],
      [], [with_gcc=yes]
   )
   if test "x$with_gcc" = xyes ; then
      AC_COMPILE_IFELSE(
         [AC_LANG_PROGRAM([[
             #ifndef __GNUC__
             #error GCC ERROR
             #endif]])], [],
         [AC_MSG_ERROR([CC doesn't appear to be a GNU-compatible compiler, which is strongly recommended for building Darshan. To force use of a non-GCC compatible compiler, add --without-gcc to your configure command line.])]
      )
   fi

   dnl runtime libraries require zlib
   CHECK_ZLIB

   dnl runtime libraries requires math library (for calculations in heatmap)
   AC_SEARCH_LIBS([round], [m])

   AC_ARG_ENABLE([ld-preload],
      [AS_HELP_STRING([--disable-ld-preload],
                      [Disables support for LD_PRELOAD library])],
      [], [enable_ld_preload=yes]
   )
   if test "x$enable_ld_preload" = xno && test "x$ENABLE_MPI" = xno ; then
      AC_MSG_ERROR([Can not disable building of LD_PRELOAD library when building Darshan without MPI support.])
   fi

   AC_ARG_ENABLE([cuserid],
      [AS_HELP_STRING([--enable-cuserid],
                      [Enables attempted use of cuserid() at run time])],
      [], [enable_cuserid=no]
   )
   if test "x$enable_cuserid" = "xyes" ; then
      AC_DEFINE([__DARSHAN_ENABLE_CUSERID], 1,
                [Define if cuserid() should be enabled])
   fi

   AC_ARG_ENABLE([group-readable-logs],
      [AS_HELP_STRING([--enable-group-readable-logs],
                      [Set log files to be group readable])],
      [], [enable_group_readable_logs=no]
   )
   if test "x$enable_group_readable_logs" = "xyes" ; then
      AC_DEFINE([__DARSHAN_GROUP_READABLE_LOGS], 1,
                [Define if Darshan should set log files to be group readable])
   fi

   AC_ARG_ENABLE([mmap-logs],
      [AS_HELP_STRING([--disable-mmap-logs],
                      [Disables ability to mmap I/O data to log file])],
      [], [enable_mmap_logs=yes]
   )
   if test "x$enable_mmap_logs" = "xyes" ; then
      AC_DEFINE([__DARSHAN_ENABLE_MMAP_LOGS], 1,
                [Define if Darshan should mmap data structures to log file])
      AC_CONFIG_FILES(share/darshan-mmap-epilog.sh)
   fi

   AC_ARG_WITH([mem-align],
      [AS_HELP_STRING([--with-mem-align@<:@=NUM@:>@],
                      [Memory alignment in bytes @<:@default=8@:>@])],
      [], [with_mem_align=no]
   )
   if test "x$with_mem_align" = xyes || test "x$with_mem_align" = xno ; then
      AC_DEFINE([__DARSHAN_MEM_ALIGNMENT], [8], [Memory alignment in bytes])
      with_mem_align=8
   else
      AC_DEFINE_UNQUOTED([__DARSHAN_MEM_ALIGNMENT], [$with_mem_align],
                         [Memory alignment in bytes])
   fi

   AC_ARG_WITH([log-path-by-env],
      [AS_HELP_STRING([--with-log-path-by-env=NAME1,NAME2,...],
                      [Comma separated list of environment variables to check for
                       log path location before the one set by --with-log-path=DIR at configure time])],
      [], [with_log_path_by_env=no]
   )
   if test "x$with_log_path_by_env" = xyes; then
      AC_MSG_ERROR(--with-log-path-by-env must be given at least one variable name)
   elif test "x$with_log_path_by_env" != xno; then
      AC_DEFINE_UNQUOTED([__DARSHAN_LOG_ENV], "$with_log_path_by_env",
                         [Comma separated list of env. variables to use for log path])
      __DARSHAN_LOG_ENV="$with_log_path_by_env"
      GOT_LOG_PATH=yes
   fi

   AC_ARG_WITH([log-hints],
      [AS_HELP_STRING([--with-log-hints=hint1=x;hint2=y,...],
                      [Semicolon-separated list of MPI-IO hints for log file write])],
      [], [with_log_hints=no]
   )
   if test "x$with_log_hints" = xyes; then
      AC_MSG_ERROR(--with-log-hints must be given an argument)
   elif test "x$with_log_hints" != xno; then
      AC_DEFINE_UNQUOTED([__DARSHAN_LOG_HINTS], "$with_log_hints",
                         [Semicolon-separated list of MPI-IO hints for log file write])
      __DARSHAN_LOG_HINTS="$with_log_hints"
      GOT_LOG_HINTS=yes
   fi

   AC_ARG_WITH([log-path],
      [AS_HELP_STRING([--with-log-path=DIR],
                      [Location to store log files at run time])],
      [], [with_log_path=no]
   )
   if test "x$with_log_path" = xyes; then
      AC_MSG_ERROR(--with-log-path must be given a pathname)
   elif test "x$with_log_path" != xno; then
      AC_DEFINE_UNQUOTED([__DARSHAN_LOG_PATH], "$with_log_path",
                         [Location to store log files at run time])
      __DARSHAN_LOG_PATH="$with_log_path"
      GOT_LOG_PATH=yes
   fi

   AC_ARG_WITH([jobid-env],
      [AS_HELP_STRING([--with-jobid-env=NAME],
                      [Name of environment variable that stores the jobid
                       (specify "NONE" if no appropriate environment variable
                       is available: Darshan will use the pid of rank 0)])],
      [], [with_jobid_env=no]
   )
   if test "x$with_jobid_env" = xyes; then
      AC_MSG_ERROR(--with-jobid-env must be given a name)
   elif test "x$with_jobid_env" != xno; then
      AC_DEFINE_UNQUOTED([__DARSHAN_JOBID], "$with_jobid_env",
                         [Name of the environment variable that stores the jobid])
      GOT_JOBID=yes
   fi

   AC_ARG_WITH([username-env],
      [AS_HELP_STRING([--with-username-env=NAME],
                      [Name of environment variable that stores the username])],
      [], [with_username_env=no]
   )
   if test "x$with_username_env" = xyes; then
      AC_MSG_ERROR(--with-username-env must be given a name)
   elif test "x$with_username_env" != xno; then
      AC_DEFINE_UNQUOTED([__DARSHAN_USERNAME_ENV], "$with_username_env",
                         [Name of the environment variable that stores the username])
   fi

   AC_ARG_WITH([mod-mem],
      [AS_HELP_STRING([--with-mod-mem=NUM],
                      [Maximum runtime memory consumption per process
                       (in MiB) across all instrumentation modules])],
      [], [with_mod_mem=no]
   )
   if test "x$with_mod_mem" = xyes; then
      AC_MSG_ERROR(--with-mod-mem must be given a number)
   elif test "x$with_mod_mem" != xno; then
      AC_DEFINE_UNQUOTED([__DARSHAN_MOD_MEM_MAX], $with_mod_mem,
                         [Maximum runtime memory consumption per process (in MiB) across all instrumentation modules])
   fi

   AC_ARG_WITH([name-mem],
      [AS_HELP_STRING([--with-name-mem=NUM],
                      [Maximum runtime memory consumption per process
                       (in MiB) for storing name records])],
      [], [with_name_mem=no]
   )
   if test "x$with_name_mem" = xyes; then
      AC_MSG_ERROR(--with-name-mem must be given a number)
   elif test "x$with_name_mem" != xno; then
      AC_DEFINE_UNQUOTED([__DARSHAN_NAME_MEM_MAX], $with_name_mem,
                         [Maximum runtime memory consumption per process (in MiB) for storing name records])
   fi

   #
   # Check for specific module enable/disable options
   #

   # NULL module
   AC_ARG_ENABLE([null-mod],
      [AS_HELP_STRING([--disable-null-mod],
                      [Disables compilation of NULL module])],
      [], [enable_null_mod=yes]
   )

   # POSIX module
   AC_ARG_ENABLE([posix-mod],
      [AS_HELP_STRING([--disable-posix-mod],
                      [Disables compilation and use of POSIX module])],
      [], [enable_posix_mod=yes]
   )

   # STDIO module
   AC_ARG_ENABLE([stdio-mod],
      [AS_HELP_STRING([--disable-stdio-mod],
                      [Disables compilation and use of STDIO module])],
      [], [enable_stdio_mod=yes]
   )

   # DXT module
   AC_ARG_ENABLE([dxt-mod],
      [AS_HELP_STRING([--disable-dxt-mod],
                      [Disables compilation and use of DXT module])],
      [], [enable_dxt_mod=yes]
   )

   # HEATMAP module
   AC_ARG_ENABLE([heatmap-mod],
      [AS_HELP_STRING([--disable-heatmap-mod],
                      [Disables compilation and use of HEATMAP module])],
      [], [enable_heatmap_mod=yes]
   )

   # MPI-IO module
   AC_ARG_ENABLE([mpiio-mod],
      [AS_HELP_STRING([--disable-mpiio-mod],
                      [Disables compilation and use of MPI-IO module (requires MPI)])],
      [], [enable_mpiio_mod=$ENABLE_MPI]
   )
   if test "x$enable_mpiio_mod" = xyes ; then
      if test "x$ENABLE_MPI" = xno ; then
         AC_MSG_ERROR([--enable-mpiio-mod is used but MPI feature is disabled])
      fi
   fi

   # AUTOPERF MPI module
   AC_ARG_ENABLE([apmpi-mod],
      [AS_HELP_STRING([--enable-apmpi-mod],
                      [Enables compilation and use of AUTOPERF MPI module (requires MPI)])],
      [], [enable_apmpi_mod=no]
   )
   if test "x$enable_apmpi_mod" = xyes ; then
      if test "x$ENABLE_MPI" = xno ; then
         AC_MSG_ERROR([--enable-apmpi-mod Autoperf MPI module requires MPI support])
      fi
      # APMPI only support MPI v3 or higher
      AC_COMPILE_IFELSE([AC_LANG_PROGRAM([[
         #include <mpi.h>
         #if MPI_VERSION < 3
         #error MPI_VERSION < 3 detected
         #endif]])], [],
         [AC_MSG_ERROR([APMPI module requires MPI version 3+.])]
      )
   fi

   AC_ARG_ENABLE([apmpi-coll-sync],
      [AS_HELP_STRING([--enable-apmpi-coll-sync],
                      [Enable sync time calculation for MPI collectives])],
      [], [enable_apmpi_coll_sync=no]
   )
   if test "x$enable_apmpi_coll_sync" = xyes ; then
      AC_DEFINE(__APMPI_COLL_SYNC, 1, Define if APMPI should enable sync time calculation for MPI collectives)
   fi

   # inform about HDF5 installs not found in default locations
   AC_ARG_WITH([hdf5],
      [AS_HELP_STRING([--with-hdf5=DIR],
                      [Installation directory for HDF5.])]
   )

   # HDF5 module (disabled by default)
   AC_ARG_ENABLE([hdf5-mod],
      [AS_HELP_STRING([--enable-hdf5-mod],
                      [Enables compilation and use of HDF5 module])]
   )

   # When --with-hdf5 is set, we automatically enable enable_hdf5_mod
   if test "x$enable_hdf5_mod" = x ; then
      if test "x$with_hdf5" != x ; then
         enable_hdf5_mod=yes
      else
         enable_hdf5_mod=no
      fi
   fi

   if test "x$enable_hdf5_mod" = xyes ; then
      if test -d "$with_hdf5" ; then
         AC_PATH_PROG(H5DUMP_CHECK, h5dump, "no", "${with_hdf5}/bin")
      else
         AC_PATH_PROG(H5DUMP_CHECK, h5dump, "no")
         # autodetect HDF5 install prefix and set with_hdf5
         with_hdf5=$(dirname $(dirname $H5DUMP_CHECK))
      fi
      if test "x$H5DUMP_CHECK" = xno || ! test -d "${with_hdf5}/lib" ; then
         AC_MSG_ERROR(m4_normalize([Darshan HDF5 module enabled but no valid HDF5 install found,
                       use --with-hdf5 to provide the HDF5 install prefix, if needed.]))
      fi

      CFLAGS="${CFLAGS} -I${with_hdf5}/include"
      DARSHAN_HDF5_LD_FLAGS="-L${with_hdf5}/lib [-Wl,-rpath=${with_hdf5}/lib -lhdf5]"

      # Checking hdf5.h is not effective, as compilation may fail for not able to
      # include mpi.h, if MPI is disabled but HDF5 is built with parallel support.
      AC_MSG_CHECKING([whether HDF5 version is at least 1.10.0])
      hdf5_version=`${with_hdf5}/bin/h5dump --version | cut -d' ' -f3`
      hdf5_version_major=`echo ${hdf5_version} | cut -d. -f1`
      hdf5_version_minor=`echo ${hdf5_version} | cut -d. -f2`
      if test $hdf5_version_major -gt 1 || (test $hdf5_version_major -eq 1 && test $hdf5_version_minor -ge 10) ; then
         AC_DEFINE([DARSHAN_HDF5_VERS_1_10_PLUS], 1,
                   [Define if HDF5 module built with version 1.10+])
         AC_MSG_RESULT(yes)
      else
         AC_MSG_RESULT(no)
      fi

      # check for specific HDF5 functions wrapped or used by Darshan
      DARSHAN_HDF5_ADD_LD_OPTS=""
      NL=$'\n'
      old_cflags="$CFLAGS"
      old_libs="$LIBS"
      CFLAGS="$CFLAGS -I ${with_hdf5}/include"
      LIBS="$LIBS -L ${with_hdf5}/lib -lhdf5 -lm -ldl -lz"
      AC_CHECK_FUNCS([H5Dflush],
                     [DARSHAN_HDF5_ADD_LD_OPTS+="--undefined=H5Dflush${NL}--wrap=H5Dflush${NL}"])
      AC_CHECK_FUNCS([H5Oopen_by_token],
                     [DARSHAN_HDF5_ADD_LD_OPTS+="--wrap=H5Oopen_by_token${NL}"])
      AC_CHECK_FUNCS([H5Sget_regular_hyperslab])
      CFLAGS="$old_cflags"
      LIBS="$old_libs"

      AC_MSG_CHECKING([whether HDF5 is built with parallel support])
      AC_COMPILE_IFELSE([AC_LANG_PROGRAM([[
         #include <H5pubconf.h>
         #ifndef H5_HAVE_PARALLEL
         #error HDF5 is built without parallel support
         #endif]])],
         [h5_have_parallel=yes],[h5_have_parallel=no]
      )
      AC_MSG_RESULT([$h5_have_parallel])
      if test "x$h5_have_parallel" = xyes ; then
         AC_DEFINE([DARSHAN_HDF5_PAR_BUILD], 1,
                   [Define if HDF5 built with parallel support])
      fi
      dnl check parallel settings against HDF5 configuration's parallel support
      if test "x$ENABLE_MPI" = xyes ; then
         if test "x$h5_have_parallel" != xyes ; then
            AC_MSG_ERROR(m4_normalize([MPI feature is enabled, but the specified HDF5 is not built with parallel support.
                         Please use an HDF5 built with parallel support.]))
         fi
      else
         if test "x$h5_have_parallel" = xyes ; then
            AC_MSG_ERROR(m4_normalize([MPI feature is disabled, but the specified HDF5 is built with parallel support.
                         Please use an HDF5 built without parallel support.]))
         fi
      fi
   elif test "x$enable_hdf5_mod" != xno ; then
      AC_MSG_ERROR(m4_normalize([--enable-hdf5-mod does not take any argument,
                   use --with-hdf5 to provide the HDF5 install prefix, if needed.]))
   fi

   # inform about PnetCDF installs not found in default locations
   AC_ARG_WITH([pnetcdf],
      [AS_HELP_STRING([--with-pnetcdf=DIR],
                      [Installation directory for PnetCDF.])]
   )

   # PnetCDF module (disabled by default)
   AC_ARG_ENABLE([pnetcdf-mod],
      [AS_HELP_STRING([--enable-pnetcdf-mod],
                      [Enables compilation and use of PnetCDF module (requires MPI)])]
   )

   # When --with-pnetcdf is set, we automatically enable enable_pnetcdf_mod
   if test "x$enable_pnetcdf_mod" = x ; then
      if test "x$with_pnetcdf" != x ; then
         enable_pnetcdf_mod=yes
      else
         enable_pnetcdf_mod=no
      fi
   fi

   if test "x$enable_pnetcdf_mod" = xyes ; then
      if test "x$ENABLE_MPI" = xno ; then
         AC_MSG_ERROR([--enable-pnetcdf-mod is used but MPI feature is disabled])
      fi
      AC_CHECK_PROGS([M4], [$M4 m4 gm4], [])
      if test "x$M4" = x ; then
         AC_MSG_ERROR(--enable-pnetcdf-mod requires a valid M4 macro processor)
      fi

      pnetcdf_valid=no
      if test "x$with_pnetcdf" != x && test -d "$with_pnetcdf" ; then
         AC_PATH_PROG(PNETCDF_CONFIG, pnetcdf-config, "no", "${with_pnetcdf}/bin")
      else
         # When --with-pnetcdf is not used, check if we can compile and link a
         # PnetCDF program using CFLAGS, LDFLAGS, and LIBS.
         saved_LIBS=$LIBS
         LIBS="$LIBS -lpnetcdf"
         AC_LINK_IFELSE([AC_LANG_PROGRAM([[
            #include <stdio.h>
            #include <mpi.h>
            #include <pnetcdf.h>
            ]], [[
               printf("%s\n", ncmpi_inq_libvers());
            ]])], [pnetcdf_valid=yes], [pnetcdf_valid=no]
         )
         LIBS="$saved_LIBS"
         if test "x$pnetcdf_valid" = xno ; then
             # See if we can find pnetcdf-config from user's $PATH.
             AC_PATH_PROG(PNETCDF_CONFIG, pnetcdf-config, "no")
         fi
         unset saved_LIBS
      fi

      # If pnetcdf-config is available, run it to obtain include and lib
      # directories of PnetCDF installation
      if test "x$pnetcdf_valid" = xno ; then
         if test "x$PNETCDF_CONFIG" != xno ; then
            inc_folder=`$PNETCDF_CONFIG --includedir`
            CFLAGS="${CFLAGS} -I${inc_folder}"
            unset inc_folder
            lib_folder=`$PNETCDF_CONFIG --libdir`
            DARSHAN_PNETCDF_LD_FLAGS="-L${lib_folder} [-Wl,-rpath=${lib_folder}]"
            unset lib_folder
         fi

         # Rudimentary check if the installed PnetCDF is valid
         AC_MSG_CHECKING([whether PnetCDF is valid])
         saved_LDFLAGS=$LDFLAGS
         saved_LIBS=$LIBS
         LDFLAGS="$DARSHAN_PNETCDF_LD_FLAGS $LDFLAGS"
         LIBS="$LIBS -lpnetcdf"
         AC_LINK_IFELSE([AC_LANG_PROGRAM([[
            #include <stdio.h>
            #include <mpi.h>
            #include <pnetcdf.h>
            ]], [[
            printf("%s\n", ncmpi_inq_libvers());
            ]])], [pnetcdf_valid=yes], [pnetcdf_valid=no]
         )
         AC_MSG_RESULT([$pnetcdf_valid])
         LDFLAGS=$saved_LDFLAGS
         LIBS=$saved_LIBS
         if test "x${pnetcdf_valid}" = xno ; then
            AC_MSG_ERROR(m4_normalize([Darshan PnetCDF module enabled but no valid PnetCDF install found,
                          use --with-pnetcdf to provide the PnetCDF install prefix, if needed.]))
         fi
         unset saved_LDFLAGS
         unset saved_LIBS
      fi

      DARSHAN_PNETCDF_LD_FLAGS="${DARSHAN_PNETCDF_LD_FLAGS} -lpnetcdf"

      AC_MSG_CHECKING([PnetCDF version number])
      AC_COMPUTE_INT([major], [PNETCDF_VERSION_MAJOR], [[#include <pnetcdf.h>]])
      AC_COMPUTE_INT([minor], [PNETCDF_VERSION_MINOR], [[#include <pnetcdf.h>]])
      AC_COMPUTE_INT([sub],   [PNETCDF_VERSION_SUB],   [[#include <pnetcdf.h>]])
      pnc_version="${major}.${minor}.${sub}"
      AC_MSG_RESULT([${pnc_version}])

      # PnetCDF only supported in library versions greater than 1.8.0
      AC_MSG_CHECKING([whether PnetCDF version is at least 1.8.0])
      if test $major -eq 1 && test $minor -lt 8 ; then
         AC_MSG_RESULT([no])
         AC_MSG_ERROR([PnetCDF version 1.8.0 and later is required.])
      else
         AC_MSG_RESULT([yes])
      fi
   elif test "x$enable_pnetcdf_mod" != xno ; then
      AC_MSG_ERROR(m4_normalize([--enable-pnetcdf-mod does not take any argument,
                   use --with-pnetcdf to provide the PnetCDF install prefix, if needed.]))
   fi

   # inform about DAOS installs not found in default locations
   AC_ARG_WITH([daos],
      [AS_HELP_STRING([--with-daos@<:@=DIR@:>@],
                      [Installation directory for DAOS.])]
   )

   # DAOS module (disabled by default)
   AC_ARG_ENABLE([daos-mod],
      [AS_HELP_STRING([--enable-daos-mod],
                      [Enables compilation and use of DAOS module])]
   )

   # When --with-daos is set, we automatically enable enable_daos_mod
   if test "x$enable_daos_mod" = x ; then
      if test "x$with_daos" != x ; then
         enable_daos_mod=yes
      else
         enable_daos_mod=no
      fi
   fi

   if test "x$enable_daos_mod" = xyes ; then
      AC_CHECK_HEADERS(m4_normalize([daos_types.h daos_prop.h daos_pool.h daos_cont.h
				     daos_obj.h daos_array.h daos_fs.h]),
		      [],
                      [AC_MSG_ERROR([Cannot find required DAOS headers])],
                      [[
		      #ifdef HAVE_DAOS_TYPES_H
                      # include <daos_types.h>
                      #endif
		      #ifdef HAVE_DAOS_PROP_H
                      # include <daos_prop.h>
                      #endif
		      #ifdef HAVE_DAOS_CONT_H
		      # include <daos_cont.h>
		      #endif
		      #ifdef HAVE_DAOS_OBJ_H
                      # include <daos_obj.h>
                      #endif
		      #ifdef HAVE_DAOS_ARRAY_H
                      # include <daos_array.h>
                      #endif
                      ]])
   elif test "x$enable_daos_mod" != xno ; then
      AC_MSG_ERROR(m4_normalize([--enable-daos-mod does not take any argument,
                   use --with-daos to provide the DAOS install prefix, if needed.]))
   fi

   # inform about CUDA installs (for cufile.h) not found in default locations
   AC_ARG_WITH([cuda],
      [AS_HELP_STRING([--with-cuda@<:@=DIR@:>@],
                      [Installation directory for CUDA (used to find cufile.h for the GDS module).])]
   )

   # GDS (NVIDIA GPUDirect Storage, cuFile API) module (disabled by default)
   AC_ARG_ENABLE([gds-mod],
      [AS_HELP_STRING([--enable-gds-mod],
                      [Enables compilation and use of GDS (cuFile API) module])]
   )

   # When --with-cuda is set, we automatically enable enable_gds_mod
   if test "x$enable_gds_mod" = x ; then
      if test "x$with_cuda" != x ; then
         enable_gds_mod=yes
      else
         enable_gds_mod=no
      fi
   fi

   gds_types=n/a
   if test "x$enable_gds_mod" = xyes ; then
      if test "x$with_cuda" != x -a "x$with_cuda" != xyes -a "x$with_cuda" != xno ; then
         CPPFLAGS="$CPPFLAGS -I$with_cuda/include"
      fi
      # compile test: fails if <cuda.h> (included by cufile.h) is unavailable.
      # That is not an error; the module falls back to private cuFile types.
      AC_CHECK_HEADERS([cufile.h], [], [], [[#include <stdbool.h>]])
      if test "x$ac_cv_header_cufile_h" = xyes ; then
         gds_types="cufile.h"
      else
         gds_types="private"
      fi
   elif test "x$enable_gds_mod" != xno ; then
      AC_MSG_ERROR(m4_normalize([--enable-gds-mod does not take any argument,
                   use --with-cuda to provide the CUDA install prefix, if needed.]))
   fi

   # BG/Q module
   AC_ARG_ENABLE([bgq-mod],
      [AS_HELP_STRING([--disable-bgq-mod],
                      [Disables compilation and use of BG/Q module (for BG/Q systems)])],
      [], [enable_bgq_mod=check]
   )
   # if bgq module not disabled, check to make sure BG/Q environment available
   if test "x$enable_bgq_mod" != xno; then
      AC_MSG_CHECKING(for BG/Q environment)
      AC_COMPILE_IFELSE([AC_LANG_PROGRAM([[
         #ifndef __bgq__
         #error __bgq__ not set
         #endif]])],
         [AC_MSG_RESULT(yes)
          enable_bgq_mod=yes],
         [AC_MSG_RESULT(no)
          AS_IF([test "x$enable_bgq_mod" = xyes],
                [AC_MSG_ERROR(BG/Q module enabled in non-BG/Q environment)])
          enable_bgq_mod=no]
      )
   fi

   # Lustre module
   AC_ARG_ENABLE([lustre-mod],
      [AS_HELP_STRING([--disable-lustre-mod],
                      [Disables compilation and use of Lustre module])],
      [], [enable_lustre_mod=check]
   )
   # if lustre module not disabled, check for needed Lustre module header
   if test x$enable_lustre_mod != xno; then
      AC_CHECK_HEADER([lustre/lustreapi.h],
         [AC_CHECK_LIB(lustreapi, llapi_layout_get_by_xattr,
             [BUILD_LUSTRE_MODULE=1
              DARSHAN_LUSTRE_LD_FLAGS="-llustreapi"
              enable_lustre_mod=yes],
             [AS_IF([test "x$enable_lustre_mod" = xyes],
                 [AC_MSG_ERROR(Cannot find required llapi_layout_get_by_xattr function for the Lustre module)])
              enable_lustre_mod=no])],
         [AS_IF([test "x$enable_lustre_mod" = xyes],
                [AC_MSG_ERROR(Cannot find required headers for the Lustre module)])
          enable_lustre_mod=no])
   fi

   AC_ARG_ENABLE([mdhim-mod],
      [AS_HELP_STRING([--enable-mdhim-mod], [Enable mdhim module])],
      [], [enable_mdhim_mod=no]
   )
   if test "x$enable_mdhim_mod" = xyes ; then
      AC_CHECK_HEADERS([mdhim.h],
         [], [AC_MSG_ERROR([mdhim requested but headers cannot be found])])
   fi

   # inform about LDMS installs not found in default locations
   AC_ARG_WITH([ldms],
      [AS_HELP_STRING([--with-ldms@<:@=DIR@:>@],
                      [Installation directory for LDMS.])]
   )

   # LDMS support (disabled by default)
   AC_ARG_ENABLE([ldms-mod],
      [AS_HELP_STRING([--enable-ldms-mod],
                      [Include LDMS for runtime I/O monitoring])]
   )

   # When --with-ldms is set, we automatically enable enable_ldms_mod
   if test "x$enable_ldms_mod" = x ; then
      if test "x$with_ldms" != x ; then
         enable_ldms_mod=yes
      else
         enable_ldms_mod=no
      fi
   fi

   if test "x$enable_ldms_mod" = xyes ; then
      if test -d "$with_ldms"; then
         LDMS_HOME="$with_ldms"
         LDFLAGS="$LDFLAGS -L${LDMS_HOME}/lib -Wl,-rpath=${LDMS_HOME}/lib"
         CPPFLAGS="$CPPFLAGS -I${LDMS_HOME}/include"
         __DARSHAN_LDMS_LINK_FLAGS="-L${LDMS_HOME}/lib"
         __DARSHAN_LDMS_INCLUDE_FLAGS="-I${LDMS_HOME}/include"
      else
         AC_MSG_ERROR([LDMS installation path, $with_ldms, is not found])
      fi

      CHECK_LDMS
   fi

   dnl sanity check some config parameters
   if test "x$GOT_LOG_PATH" != xyes ; then
      AC_MSG_ERROR(must provide --with-log-path=<path> _or_ --with-log-path-by-env=<variable list> argument to configure.)
   fi

   if test "x$GOT_JOBID" != xyes ; then
      AC_MSG_ERROR(must provide --with-jobid-env=<name> argument to configure.)
   fi

   # checks to see how we can print 64 bit values on this architecture
   gt_INTTYPES_PRI
   if test "x$PRI_MACROS_BROKEN" = x1; then
      AC_MSG_ERROR(PRI_xx macros are broken)
   else
      AC_CHECK_HEADERS([inttypes.h], [], [AC_MSG_ERROR(Couldn't find inttypes.h)])
   fi

   dnl Check byte ordering
   AC_C_BIGENDIAN

   dnl temporarily set large file flags just for this test; we don't want
   dnl it to propagate to the makefile because of zlib bugs
   old_cflags="$CFLAGS"
   CFLAGS="$CFLAGS -D_FILE_OFFSET_BITS=64 -D_LARGEFILE64_SOURCE"
   AC_CHECK_TYPES([struct aiocb64],[],[],[[#include <aio.h>]])
   AC_CHECK_TYPES([off64_t])
   CFLAGS="$old_cflags"

   AC_CHECK_HEADERS(mntent.h sys/mount.h stdatomic.h)

   # check for availablity of rdtscp intrinsic on this platform
   # NOTE: we only care about finding the gnu compiler intrinsic for use in
   # limited cases; this isn't meant to be universally portable.
   AC_CHECK_HEADERS([x86intrin.h])
   AS_IF([test "$ac_cv_header_x86intrin_h" = "yes"], [
     XXX_PROGRAM="
   #ifdef HAVE_X86INTRIN_H
   #include <x86intrin.h>
   #endif
   int main(void) {
       unsigned int flag;
       return __rdtscp(&flag);
   }
   "
     AC_MSG_CHECKING([if __rdtscp() intrinsic is supported])
     AC_COMPILE_IFELSE(
       [AC_LANG_SOURCE([$XXX_PROGRAM])],
       AC_MSG_RESULT([yes])
       AC_DEFINE(HAVE_RDTSCP_INTRINSIC, 1, Define if __rdtscp() intrinsic is available)
       HAVE_RDTSCP=1,
       [AC_MSG_RESULT([no])]
     )
   ])

   rdtscp_num=
   AC_ARG_ENABLE(rdtscp,
   [  --enable-rdtscp=<num>   Use RDTSCP intrinsic for timing, with specified base frequency],
       [
       if test x$enableval = xyes; then
           AC_MSG_ERROR(--enable-rdtscp must be given a number argument)
       else
           USE_RDTSCP=1,
           AC_DEFINE_UNQUOTED(__DARSHAN_RDTSCP_FREQUENCY, ${enableval}, base frequency of RDTSCP intrinsic)
       fi
       if test x$HAVE_RDTSCP != x1; then
           AC_MSG_ERROR(attempted to enable rdtscp timer, but it is not supported on this platform)
       else
           rdtscp_num=${enableval}
       fi
       ],
       []
   )

   #
   # Begin tests for MPI-enabled builds
   #

   if test "x$ENABLE_MPI" = xyes ; then

      # check for OpenMPI
      # NOTE: this check is needed due to a bug observed in some OpenMPI
      # versions triggered by Darshan's MPI-IO module usage of the
      # MPI_File_get_byte_offset() routine. For applications that create
      # zero-length datatypes, then read/write to them, it can trigger a
      # seg fault due to a divide by zero condition in OpenMPI. See the
      # following Darshan issue for more details:
      #   https://xgitlab.cels.anl.gov/darshan/darshan/-/issues/317
      AC_COMPILE_IFELSE([AC_LANG_PROGRAM(,[
         #include <mpi.h>
         #ifdef OPEN_MPI
         #error OPENMPI FOUND
         #endif
         ])],
         [is_ompi=0], [is_ompi=1])

      if test "x$is_ompi" = x1 ; then
         AC_DEFINE(HAVE_OPEN_MPI, 1, [Define if OpenMPI is being used])

         dnl Check if version is 5.0.6 or later
         AC_MSG_CHECKING([Check if OpenMPI version is 5.0.6 or later])
         AC_COMPILE_IFELSE([AC_LANG_PROGRAM([[#include <mpi.h>
#if (OMPI_MAJOR_VERSION*1000000 + OMPI_MINOR_VERSION*1000 + OMPI_RELEASE_VERSION < 5000006)
      choke me
#endif
         ]])], [ompi_ge_5_0_6=1], [ompi_ge_5_0_6=0])
         AC_MSG_RESULT([$ompi_ge_5_0_6])
         AC_DEFINE_UNQUOTED(OMPI_GE_5_0_6, [$ompi_ge_5_0_6],
                   [Define if OpenMPI version is 5.0.6 or later])
      fi

      if test "x$GOT_LOG_HINTS" != xyes ; then
         # set default hints
         __DARSHAN_LOG_HINTS_DEFAULT="romio_no_indep_rw=true;cb_nodes=4"

         if test "x$is_ompi" = x1 ; then
            # OpenMPI 5.0.5 and priors contain a bug that can corrupt the
            # Darshan log files. The bug is related to file locking protocols
            # implemented when data sieving is enabled. Setting hint cb_nodes
            # to 1 can avoid the bug, but may make writing log files slow.
            # For more information, see PR 1070,
            # https://github.com/darshan-hpc/darshan/pull/1070
            #
            # However, 5.0.6 and later can cause serialization of file writes
            # See https://github.com/open-mpi/ompi/issues/13376
            # To mimize the performance impact of writing the log file, we set
            # hint cb_nodes to 1.
            #
            # Note hint romio_no_indep_rw is an MPI thing, not implemented in
            # OpenMPI.
            #
            __DARSHAN_LOG_HINTS_DEFAULT="cb_nodes=1"

            # if test "x$ompi_ge_5_0_6" = x0 ; then
            #    __DARSHAN_LOG_HINTS_DEFAULT="romio_no_indep_rw=true;cb_nodes=1"
            # else
            #    __DARSHAN_LOG_HINTS_DEFAULT="romio_no_indep_rw=true;cb_nodes=4"
            # fi
         fi
         __DARSHAN_LOG_HINTS=$__DARSHAN_LOG_HINTS_DEFAULT
      fi

      # determine if the MPI library includes MPI-IO functions or not
      AC_MSG_CHECKING(for MPI-IO support in MPI)
      AC_CHECK_FUNC([MPI_File_open],[],
         [AC_SEARCH_LIBS([MPI_File_open], [mpi mpio],
          [], [AC_MSG_ERROR(Darshan requires a version of MPI with MPI-IO support)])]
      )

      # At some point MPI converted most API functions to be const correct.  We
      # need to test for this to determine how to define MPI wrappers in
      # Darshan.  First we try compiling without cost qualifiers.
      old_cflags="$CFLAGS"
      CFLAGS="$CFLAGS -Werror"
      AC_MSG_CHECKING(for MPI prototypes without const qualifier)
      AC_COMPILE_IFELSE([AC_LANG_PROGRAM([
         #include <mpi.h>
         int MPI_File_open(MPI_Comm comm, char *filename, int amode,
             MPI_Info info, MPI_File *fh)
             {return 0;}
         ],[])],
         [AC_MSG_RESULT(yes)
          AS_IF([test "x$BUILD_APMPI_MODULE" = "x1"],
                AC_MSG_ERROR(APMPI module requires MPI version 3+))],
         [AC_MSG_RESULT(no)

          # unable to compile without const qualifiers.  Let's try again with
          # const qualifiers.
          AC_MSG_CHECKING(for MPI prototypes with const qualifier)
          AC_COMPILE_IFELSE([AC_LANG_PROGRAM([
             #include <mpi.h>
             int MPI_File_open(MPI_Comm comm, const char *filename, int amode,
                 MPI_Info info, MPI_File *fh)
                 {return 0;}
             ],[])],
             [AC_MSG_RESULT(yes)
              AC_DEFINE(HAVE_MPI_CONST, 1, Define if MPI prototypes use const qualifier)],
             [AC_MSG_ERROR(Darshan is unable to find a compatible MPI_File_open prototype)]
          )]
      )
      CFLAGS="$old_cflags"

      # determine if mpicc can create shared libraries that use MPI functions
      old_cflags="$CFLAGS"
      CFLAGS="$CFLAGS -shared -fpic -DPIC"
      old_libs="$LIBS"
      LIBS="$LIBS -ldl"
      AC_MSG_CHECKING(for shared libraries in MPI)
      AC_CHECK_FUNC([MPI_Comm_size], [],
         [AC_SEARCH_LIBS([MPI_Comm_size],[mpi mpich],[AC_MSG_RESULT(yes)],
             [AC_MSG_RESULT(no)
              AC_MSG_WARN(mpicc doesn't support shared objects; disabling LD_PRELOAD library)
              enable_ld_preload=no])]
      )
      CFLAGS="$old_cflags"
      LIBS="$old_libs"

      # if this version of MPI defines an MPIO_Request type, then we assume that
      # we should use it in the nonblocking MPI-IO functions.  This is necessary
      # for MPI 1.x implementations that did not use generalized requests yet in
      # MPI-IO.  Later MPI implementations might typedef MPIO_Request to MPI_Request
      # so there is no  harm in using the former if it is available there.
      AC_CHECK_TYPE([MPIO_Request],
                    [ac_mpi_req_type=MPIO_Request],
                    [ac_mpi_req_type=MPI_Request],
                    [[#include <mpi.h>]]
      )
      AC_DEFINE_UNQUOTED([__D_MPI_REQUEST], $ac_mpi_req_type,
                         [Generalized request type for MPI-IO])

      # attempt to detect library naming convention in MPI compiler script
      AC_MSG_CHECKING([for old (pre-3.1.1) style MPICH library naming convention])
      AS_IF([$CC -show foo.c -o foo >& /dev/null],
            [AS_IF([$CC -show foo.c -o foo |grep lmpich >& /dev/null],
                   [MPICH_LIB_OLD=1], [MPICH_LIB_OLD=0])
             AS_IF([test "x$MPICH_LIB_OLD" = x1],
                   [AC_MSG_RESULT(yes)], [AC_MSG_RESULT(no)])],
            [AC_MSG_RESULT(no)]
      )

      dnl MPI_Count was first introduced in MPI 3.0. Check MPI-IOfunctions that make
      dnl use of MPI_Count.
      AC_CHECK_FUNCS([MPI_File_read_c \
                      MPI_File_read_all_c \
                      MPI_File_read_all_begin_c \
                      MPI_File_read_at_c \
                      MPI_File_read_at_all_c \
                      MPI_File_read_at_all_begin_c \
                      MPI_File_read_ordered_c \
                      MPI_File_read_ordered_begin_c \
                      MPI_File_read_shared_c \
                      MPI_File_write_c \
                      MPI_File_write_all_c \
                      MPI_File_write_all_begin_c \
                      MPI_File_write_at_c \
                      MPI_File_write_at_all_c \
                      MPI_File_write_at_all_begin_c \
                      MPI_File_write_ordered_c \
                      MPI_File_write_ordered_begin_c \
                      MPI_File_write_shared_c \
                      MPI_File_iread_c \
                      MPI_File_iread_all_c \
                      MPI_File_iread_at_c \
                      MPI_File_iread_at_all_c \
                      MPI_File_iread_shared_c \
                      MPI_File_iwrite_c \
                      MPI_File_iwrite_all_c \
                      MPI_File_iwrite_at_c \
                      MPI_File_iwrite_at_all_c \
                      MPI_File_iwrite_shared_c],
                     [have_mpi_io_large_count_apis=yes],
                     [have_mpi_io_large_count_apis=no])

      if test "x$have_mpi_io_large_count_apis" = "xyes" ; then
         AC_DEFINE(HAVE_MPI_LARGE_COUNT, 1,
                   [Define if MPI-IO support large count feature])
         AC_SUBST(HAVE_MPI_LARGE_COUNT, [1])
      fi

      ac_mpi_path=`AS_DIRNAME(["$CC"])`
      if test "x$ac_mpi_path" = "x." ; then
         AC_PATH_PROGS(mpicc_path, ${CC})
         ac_mpi_path=`AS_DIRNAME(["$mpicc_path"])`
      fi
      AC_PATH_PROGS(TESTMPIRUN, mpiexec mpirun, [], [$ac_mpi_path])
      AC_SUBST(TESTMPIRUN)
   else
      have_mpi_io_large_count_apis=no
   fi

   #
   # End of MPI-only checks
   #

   # Newer glibc implementations will redirect fscanf calls to
   # __isoc99_fscanf calls. To properly handle this, we detect the
   # presence of the __isoc99_fscanf symbol and compile it's wrapper
   # if found. Otherwise, we will use the traditional fscanf wrapper.
   # We must only wrap one of these calls to avoid multiple definition
   # errors when building Darshan.
   # Starting with glibc 2.38, standard headers automatically redirect fscanf
   # calls to __isoc23_fscanf when compiling under C23 or GNU feature macros.
   AC_CHECK_FUNCS([__isoc23_fscanf],
      [DARSHAN_STDIO_ADD_FSCANF_LD_OPTS="--wrap=__isoc23_fscanf"],
      [AC_CHECK_FUNCS([__isoc99_fscanf],
          [DARSHAN_STDIO_ADD_FSCANF_LD_OPTS="--wrap=__isoc99_fscanf"],
          [DARSHAN_STDIO_ADD_FSCANF_LD_OPTS="--wrap=fscanf"])]
   )

   # look for glibc-specific functions
   AC_CHECK_FUNCS([pwritev preadv pwritev2 preadv2])

   # allow users to opt out of wrapping of _exit as a shutdown hook in
   # Darshan's non-MPI mode, in case this functionality is problematic
   AC_ARG_ENABLE([exit-wrapper],
      [AS_HELP_STRING([--disable-exit-wrapper],
                      [Disables wrapping of _exit() calls as last ditch shutdown
                       hook for the Darshan library when used in non-MPI mode.])],
      [], [enable_exit_wrapper=yes])
   if test "x$enable_exit_wrapper" = "xyes" ; then
      AC_DEFINE([__DARSHAN_ENABLE_EXIT_WRAPPER], 1,
                [Define if the Darshan runtime library should wrap _exit() calls])
   fi

   DARSHAN_VERSION="AC_PACKAGE_VERSION"
   AC_SUBST(LDFLAGS)
   AC_SUBST(__DARSHAN_LOG_PATH)
   AC_SUBST(__DARSHAN_LOG_ENV)
   AC_SUBST(DARSHAN_VERSION)
   AC_SUBST(MPICH_LIB_OLD)
   AC_SUBST(DARSHAN_STDIO_ADD_FSCANF_LD_OPTS)
   AC_SUBST(DARSHAN_HDF5_ADD_LD_OPTS)
   AC_SUBST(DARSHAN_HDF5_LD_FLAGS)
   AC_SUBST(DARSHAN_PNETCDF_LD_FLAGS)
   AC_SUBST(DARSHAN_LUSTRE_LD_FLAGS)
else
   enable_mmap_logs=no
   enable_ld_preload=no
   enable_null_mod=no
   enable_posix_mod=no
   enable_stdio_mod=no
   enable_dxt_mod=no
   enable_heatmap_mod=no
   enable_mpiio_mod=no
   enable_apmpi_mod=no
   enable_hdf5_mod=no
   enable_pnetcdf_mod=no
   enable_bgq_mod=no
   enable_lustre_mod=no
   enable_mdhim_mod=no
   enable_ldms_mod=no
   with_log_path=
   with_jobid_env=
   have_mpi_io_large_count_apis=no
   is_ompi=0
fi

# __DARSHAN_LOG_HINTS is used by both MPI and non-MPI configurations
AC_DEFINE_UNQUOTED([__DARSHAN_LOG_HINTS], "$__DARSHAN_LOG_HINTS",
                   [Comma-separated list of MPI-IO hints for log file write])

AC_SUBST(ENABLE_LD_PRELOAD, ["$enable_ld_preload"])
AC_SUBST(ENABLE_CUSERID, ["$enable_cuserid"])
AC_SUBST(ENABLE_GROUP_READABLE_LOGS, ["$enable_group_readable_logs"])
AC_SUBST(ENABLE_MMAP_LOGS, ["$enable_mmap_logs"])
AC_SUBST(ENABLE_NULL_MOD, ["$enable_null_mod"])
AC_SUBST(ENABLE_POSIX_MOD, ["$enable_posix_mod"])
AC_SUBST(ENABLE_STDIO_MOD, ["$enable_stdio_mod"])
AC_SUBST(ENABLE_DXT_MOD, ["$enable_dxt_mod"])
AC_SUBST(ENABLE_HEATMAP_MOD, ["$enable_heatmap_mod"])
AC_SUBST(ENABLE_MPIIO_MOD, ["$enable_mpiio_mod"])
AC_SUBST(ENABLE_APMPI_MOD, ["$enable_apmpi_mod"])
AC_SUBST(ENABLE_APMPI_COLL_SYNC, ["$enable_apmpi_coll_sync"])
AC_SUBST(ENABLE_HDF5_MOD, ["$enable_hdf5_mod"])
AC_SUBST(ENABLE_PNETCDF_MOD, ["$enable_pnetcdf_mod"])
AC_SUBST(ENABLE_DAOS_MOD, ["$enable_daos_mod"])
AC_SUBST(ENABLE_GDS_MOD, ["$enable_gds_mod"])
AC_SUBST(ENABLE_BGQ_MOD, ["$enable_bgq_mod"])
AC_SUBST(ENABLE_LUSTRE_MOD, ["$enable_lustre_mod"])
AC_SUBST(ENABLE_MDHIM_MOD, ["$enable_mdhim_mod"])
AC_SUBST(ENABLE_LDMS_MOD, ["$enable_ldms_mod"])
AC_SUBST(ENABLE_RDTSCP_NUM, ["$rdtscp_num"])
AC_SUBST(ENABLE_EXIT_WRAPPER, ["$enable_exit_wrapper"])
AC_SUBST(ZLIB_HOME, ["$ZLIB_HOME"])
AC_SUBST(MEM_ALIGN, ["$with_mem_align"])
AC_SUBST(DARSHAN_LOG_HINTS, ["$__DARSHAN_LOG_HINTS"])
AC_SUBST(JOBID_ENV, ["$with_jobid_env"])
AC_SUBST(USERNAME_ENV, ["$with_username_env"])
AC_SUBST(MOD_MEM, ["$with_mod_mem"])
AC_SUBST(NAME_MEM, ["$with_name_mem"])
AC_SUBST(HDF5_PATH, ["$with_hdf5"])
AC_SUBST(PNETCDF_PATH, ["$with_pnetcdf"])
AC_SUBST(DAOS_PATH, ["$with_daos"])
AC_SUBST(LDMS_PATH, ["$LDMS_HOME"])
AC_SUBST(HAVE_OPEN_MPI, ["$is_ompi"])
AC_SUBST(OMPI_GE_5_0_6, ["$ompi_ge_5_0_6"])

AM_CONDITIONAL(ENABLE_MMAP_LOGS,    [test "x$enable_mmap_logs"   = xyes])
AM_CONDITIONAL(ENABLE_LDPRELOAD,    [test "x$enable_ld_preload"  = xyes])
AM_CONDITIONAL(ENABLE_STATIC,       [test "x$use_mpi"            = xyes])
AM_CONDITIONAL(BUILD_NULL_MODULE,   [test "x$enable_null_mod"    = xyes])
AM_CONDITIONAL(BUILD_POSIX_MODULE,  [test "x$enable_posix_mod"   = xyes])
AM_CONDITIONAL(BUILD_STDIO_MODULE,  [test "x$enable_stdio_mod"   = xyes])
AM_CONDITIONAL(BUILD_DXT_MODULE,    [test "x$enable_dxt_mod"     = xyes])
AM_CONDITIONAL(BUILD_MPIIO_MODULE,  [test "x$enable_mpiio_mod"   = xyes])
AM_CONDITIONAL(BUILD_HDF5_MODULE,   [test "x$enable_hdf5_mod"    = xyes])
AM_CONDITIONAL(BUILD_PNETCDF_MODULE,[test "x$enable_pnetcdf_mod" = xyes])
AM_CONDITIONAL(BUILD_BGQ_MODULE,    [test "x$enable_bgq_mod"     = xyes])
AM_CONDITIONAL(BUILD_LUSTRE_MODULE, [test "x$enable_lustre_mod"  = xyes])
AM_CONDITIONAL(BUILD_MDHIM_MODULE,  [test "x$enable_mdhim_mod"   = xyes])
AM_CONDITIONAL(BUILD_APMPI_MODULE,  [test "x$enable_apmpi_mod"   = xyes])
AM_CONDITIONAL(BUILD_HEATMAP_MODULE,[test "x$enable_heatmap_mod" = xyes])
AM_CONDITIONAL(BUILD_DAOS_MODULE,   [test "x$enable_daos_mod"    = xyes])
AM_CONDITIONAL(BUILD_GDS_MODULE,    [test "x$enable_gds_mod"     = xyes])
AM_CONDITIONAL(HAVE_LDMS,           [test "x$enable_ldms_mod"    = xyes])

AC_CONFIG_FILES(Makefile \
                darshan-config \
                darshan-mk-log-dirs.pl \
                lib/Makefile \
                test/Makefile \
                pkgconfig/Makefile \
                pkgconfig/darshan-runtime.pc \
                share/Makefile \
                share/craype-1.x/Makefile \
                share/craype-1.x/darshan-module \
                share/craype-2.x/Makefile \
                share/craype-2.x/darshan-module \
                share/mpi-profile/Makefile \
                share/mpi-profile/darshan-cc.conf \
                share/mpi-profile/darshan-cxx.conf \
                share/mpi-profile/darshan-f.conf \
                share/mpi-profile/darshan-cc-static.conf \
                share/mpi-profile/darshan-cxx-static.conf \
                share/mpi-profile/darshan-f-static.conf \
                share/ld-opts/Makefile \
                share/ld-opts/darshan-stdio-ld-opts \
                share/ld-opts/darshan-hdf5-ld-opts \
)

AC_OUTPUT

if test "x$enable_darshan_runtime" = xyes ; then
   # sanitize log path output
   if test "x$with_log_path_by_env" != xno ; then
      __log_path_by_env=$with_log_path_by_env
   else
      __log_path_by_env="N/A"
   fi
   if test "x$with_log_path" != xno ; then
      __log_path=$with_log_path
   else
      __log_path="N/A"
   fi
   # add extra details for HDF5, PnetCDF, and APMPI if enabled
   if test "x$enable_hdf5_mod" = xyes ; then
      enable_hdf5_mod="yes (using HDF5 $hdf5_version)"
   fi
   if test "x$enable_pnetcdf_mod" = xyes ; then
      if test -n "$pnc_version" ; then
         enable_pnetcdf_mod="yes (using PnetCDF $pnc_version)"
      fi
   fi
   if test "x$enable_apmpi_mod" = xyes ; then
      if test "x$enable_apmpi_coll_sync" = xyes ; then
         enable_apmpi_mod="yes (collective sync mode)"
      fi
   fi
   echo "------------------------------------------------------------------------------
   ${PACKAGE_NAME} Version ${PACKAGE_VERSION} configured with the following features:"
   if test "x$ENABLE_MPI" = xyes ; then
      echo "\
           MPI C compiler                - $CC"
   else
      echo "\
           C compiler                    - $CC"
   fi
   echo "\
           GCC-compatible compiler       - $with_gcc
           NULL          module support  - $enable_null_mod
           POSIX         module support  - $enable_posix_mod
           STDIO         module support  - $enable_stdio_mod
           DXT           module support  - $enable_dxt_mod
           MPI-IO        module support  - $enable_mpiio_mod
           AUTOPERF MPI  module support  - $enable_apmpi_mod
           PnetCDF       module support  - $enable_pnetcdf_mod
           HDF5          module support  - $enable_hdf5_mod
           Lustre        module support  - $enable_lustre_mod
           DAOS          module support  - $enable_daos_mod
           GDS           module support  - $enable_gds_mod
           GDS module types              - $gds_types
           BG/Q          module support  - $enable_bgq_mod
           MDHIM         module support  - $enable_mdhim_mod
           HEATMAP       module support  - $enable_heatmap_mod
           LDMS          runtime module  - $enable_ldms_mod
           Memory alignment in bytes     - $with_mem_align
           Log file env variables        - $__log_path_by_env
           Location of Darshan log files - $__log_path
           Job ID env variable           - $with_jobid_env
           MPI-IO hints                  - $__DARSHAN_LOG_HINTS
           MPI-IO large-count support    - $have_mpi_io_large_count_apis"
fi
