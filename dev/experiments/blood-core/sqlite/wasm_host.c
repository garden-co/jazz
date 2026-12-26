/* What SQLite needs from its host in a freestanding Wasm module, for in-memory databases only.
 * Blood's runtime provides blood_alloc and blood_free; the Rust twin defines the same two. */
#include <stddef.h>
#include <string.h>
#include <stdlib.h>
#include <time.h>
#include "sqlite3.h"

void *blood_alloc(size_t n, size_t align);
void blood_free(void *p, size_t n);

/* free gets no size, so each block starts with its size. wasm-shim.h gives these their link names. */
void *malloc(size_t n) {
  size_t *p = blood_alloc(n + 16, 16);
  if (!p) return 0;
  p[0] = n;
  return (char *)p + 16;
}
static size_t *head(void *p) { return (size_t *)((char *)p - 16); }
void free(void *p) { if (p) blood_free(head(p), head(p)[0] + 16); }
void *realloc(void *p, size_t n) {
  if (!p) return malloc(n);
  void *q = malloc(n);
  if (!q) return 0;
  size_t old = head(p)[0];
  memcpy(q, p, old < n ? old : n);
  free(p);
  return q;
}
/* Not reached by this workload. */
struct tm *localtime(const time_t *t) { return 0; }
void putchar_(char c) {}

/* No files: opening one fails, so only ":memory:" works. */
static int vfs_open(sqlite3_vfs *v, const char *n, sqlite3_file *f, int fl, int *o) { f->pMethods = 0; return SQLITE_CANTOPEN; }
static int vfs_delete(sqlite3_vfs *v, const char *n, int s) { return SQLITE_OK; }
static int vfs_access(sqlite3_vfs *v, const char *n, int fl, int *r) { *r = 0; return SQLITE_OK; }
static int vfs_path(sqlite3_vfs *v, const char *n, int c, char *o) { if (c < 1) return SQLITE_CANTOPEN; o[0] = 0; return SQLITE_OK; }
/* A fixed seed and clock keep the benchmark repeatable. Not for real use. */
static int vfs_random(sqlite3_vfs *v, int n, char *o) { for (int i = 0; i < n; i++) o[i] = (char)(i * 37 + 11); return n; }
static int vfs_sleep(sqlite3_vfs *v, int us) { return us; }
static int vfs_time(sqlite3_vfs *v, double *t) { *t = 2461398.5; return SQLITE_OK; }
static sqlite3_vfs memory_only = { 1, sizeof(sqlite3_file), 512, 0, "memory-only", 0, vfs_open, vfs_delete, vfs_access, vfs_path, 0, 0, 0, 0, vfs_random, vfs_sleep, vfs_time, 0 };
int sqlite3_os_init(void) { return sqlite3_vfs_register(&memory_only, 1); }
int sqlite3_os_end(void) { return SQLITE_OK; }

