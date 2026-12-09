// Async XrdCl client for exercising the Darshan XRDCL module.
//
//   async_client [url]               8 async 4 KiB reads, wait for all, close
//   async_client [url] --exit-early  issue the reads and exit(0) without
//                                    waiting (completions arrive after, or
//                                    during, Darshan shutdown)
#include <XrdCl/XrdClFile.hh>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string>

static const int NREADS = 8;
static const uint32_t BLK = 4096;

// Counts completions; lives for the whole process so that late completions
// (--exit-early) never touch freed memory.
struct Counter : XrdCl::ResponseHandler {
  std::mutex m;
  std::condition_variable cv;
  int done = 0, failed = 0;
  void HandleResponse(XrdCl::XRootDStatus *st, XrdCl::AnyObject *rsp) override {
    {
      std::lock_guard<std::mutex> l(m);
      done++;
      if (!st->IsOK()) failed++;
    }
    delete st;
    delete rsp;
    cv.notify_all();
  }
};

static Counter counter;
static char bufs[NREADS][BLK];

int main(int argc, char **argv) {
  std::string url = "root://localhost:11094//client_test.dat";
  bool early = false;
  for (int i = 1; i < argc; i++) {
    if (!strcmp(argv[i], "--exit-early")) early = true;
    else url = argv[i];
  }

  XrdCl::File *f = new XrdCl::File;  // never destroyed: exit() must be safe too
  XrdCl::XRootDStatus st = f->Open(url, XrdCl::OpenFlags::Read);
  if (!st.IsOK()) { fprintf(stderr, "open failed: %s\n", st.ToStr().c_str()); return 1; }

  for (int i = 0; i < NREADS; i++) {
    st = f->Read((uint64_t)i * BLK, BLK, bufs[i], &counter);
    if (!st.IsOK()) { fprintf(stderr, "read issue failed: %s\n", st.ToStr().c_str()); return 1; }
  }

  if (early) {
    printf("issued %d reads, exiting without waiting\n", NREADS);
    fflush(stdout);
    exit(0);
  }

  {
    std::unique_lock<std::mutex> l(counter.m);
    counter.cv.wait(l, [] { return counter.done == NREADS; });
  }
  printf("%d async reads completed, %d failed\n", counter.done, counter.failed);

  st = f->Close();
  if (!st.IsOK()) { fprintf(stderr, "close failed: %s\n", st.ToStr().c_str()); return 1; }
  delete f;
  return counter.failed ? 1 : 0;
}
