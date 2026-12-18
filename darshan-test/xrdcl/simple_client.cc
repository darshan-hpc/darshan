// Minimal XrdCl client: write a patterned file, read it back with a plain
// Read, then fetch several disjoint extents with a single VectorRead.
#include <XrdCl/XrdClFile.hh>
#include <XrdCl/XrdClFileSystem.hh>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

static void check(const XrdCl::XRootDStatus &st, const char *what) {
  if (!st.IsOK()) {
    fprintf(stderr, "%s failed: %s\n", what, st.ToStr().c_str());
    exit(1);
  }
}

// Byte at file offset `off` is deterministic so reads can be verified.
static inline char pattern(uint64_t off) { return (char)('A' + (off / 4096) % 26); }

int main(int argc, char **argv) {
  std::string url = argc > 1 ? argv[1] : "root://localhost:11094//client_test.dat";
  const uint64_t fsize = 1 << 20;  // 1 MiB

  XrdCl::File f;

  // 1. write the file in 64 KiB pieces
  check(f.Open(url, XrdCl::OpenFlags::Delete | XrdCl::OpenFlags::Update,
               XrdCl::Access::UR | XrdCl::Access::UW), "open(write)");
  std::vector<char> blk(64 * 1024);
  for (uint64_t off = 0; off < fsize; off += blk.size()) {
    for (size_t i = 0; i < blk.size(); i++) blk[i] = pattern(off + i);
    check(f.Write(off, blk.size(), blk.data()), "write");
  }
  check(f.Close(), "close");

  // 2. read back
  check(f.Open(url, XrdCl::OpenFlags::Read), "open(read)");

  XrdCl::StatInfo *info = nullptr;
  check(f.Stat(false, info), "stat");
  printf("size on server: %lu\n", (unsigned long)info->GetSize());
  delete info;

  // plain contiguous read
  char buf[256];
  uint32_t got = 0;
  check(f.Read(0, sizeof(buf), buf, got), "read");
  printf("Read:       %u bytes at offset 0\n", got);

  // 3. vectored read: one request, five disjoint, uneven extents
  struct { uint64_t off; uint32_t len; } ext[] = {
      {0, 1000}, {8192, 4096}, {100000, 512}, {500000, 2048}, {1048000, 500}};
  XrdCl::ChunkList chunks;
  uint32_t total = 0;
  for (auto &e : ext) { chunks.push_back(XrdCl::ChunkInfo(e.off, e.len)); total += e.len; }

  std::vector<char> vbuf(total);
  XrdCl::VectorReadInfo *vri = nullptr;
  check(f.VectorRead(chunks, vbuf.data(), vri), "vectorread");
  printf("VectorRead: %zu chunks requested, %u bytes returned\n",
         chunks.size(), vri->GetSize());

  // verify every returned chunk against the pattern
  size_t bad = 0;
  for (auto &c : vri->GetChunks()) {
    const char *p = (const char *)c.buffer;
    for (uint32_t i = 0; i < c.length; i++) bad += (p[i] != pattern(c.offset + i));
    printf("  chunk off=%-8lu len=%u\n", (unsigned long)c.offset, c.length);
  }
  printf("verify: %s\n", bad ? "MISMATCH" : "ok");
  delete vri;

  check(f.Close(), "close");
  return bad ? 1 : 0;
}
