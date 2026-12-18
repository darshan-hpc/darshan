#!/bin/bash
# Every XrdCl::File and XrdCl::FileSystem symbol that libdarshan.so defines must also be exported
# by libXrdCl.so. A symbol missing from libXrdCl.so is a typo or a signature
# mismatch (e.g. after an XRootD upgrade changed a parameter type), and the
# corresponding wrapper would fail at run time. Run this first after upgrading
# XRootD.
#
# usage: check-symbols.sh <libdarshan.so> [libXrdCl.so]
set -u
DARSHAN_LIB=${1:?usage: check-symbols.sh <libdarshan.so> [libXrdCl.so]}
XRDCL_LIB=${2:-$(spack location -i xrootd)/lib/libXrdCl.so}

defined() { nm -D --defined-only "$1" | awk '{print $3}' | grep -E '^_ZN5XrdCl(4File|10FileSystem)' | sort; }

ours=$(defined "$DARSHAN_LIB")
theirs=$(defined "$XRDCL_LIB")
n=$(echo "$ours" | grep -c .)
missing=$(comm -23 <(echo "$ours") <(echo "$theirs"))

echo "libdarshan.so defines $n XrdCl::File/FileSystem symbols"
if [ -n "$missing" ]; then
    echo "FAIL: not exported by $XRDCL_LIB:"
    echo "$missing" | c++filt
    exit 1
fi
echo "PASS: all are exported by $XRDCL_LIB"
