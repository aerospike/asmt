/*
 * test_zfile.c
 *
 * Copyright (C) 2026 Aerospike, Inc.
 *
 * Portions may be licensed to Aerospike, Inc. under one or more contributor
 * license agreements.
 *
 * This program is free software: you can redistribute it and/or modify it under
 * the terms of the GNU Affero General Public License as published by the Free
 * Software Foundation, either version 3 of the License, or (at your option) any
 * later version.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
 * FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License for more
 * details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see http://www.gnu.org/licenses/
 */

//==========================================================
// Unit tests for compressed (-z) segment files.
//
// zwrite_file() used to hand the whole segment size to zlib's 32-bit avail_in,
// so a segment of 4 GiB or more was compressed as (size mod 4 GiB) bytes: an
// exact multiple of 4 GiB gave an empty stream (a 44-byte file), anything else
// a valid-looking but truncated one. zread_file() accepted a stream that ended
// early, so the restore succeeded with the tail of the segment left as zeros,
// and get_file_nsnm_compressed() read the namespace name of an empty file from
// an uninitialized buffer (i.e. some earlier file's name).
//
// Each case runs in a child process, so a crash (e.g. writing past the end of
// a segment) is reported as a failure rather than ending the run. The two
// 4 GiB round trips run only with --full: each restores into a 4 GiB file under
// TMPDIR (or /tmp), one at a time, so they need about 4.3 GiB of free space
// there (RAM, if it is a tmpfs) and take about 20 seconds.
//

int asmt_main_unused(int argc, char* argv[]);
#define main asmt_main_unused
#include "asmt.c"
#undef main

#include <stdio.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/wait.h>

#define MiB ((size_t)1 << 20)
#define GiB ((size_t)1 << 30)

static char g_dir[PATH_MAX];
static char g_dir_saved[PATH_MAX];

// craft_file() and friends write under g_dir; point them elsewhere for a while.
static char*
g_dir_override(const char* dir)
{
	snprintf(g_dir_saved, sizeof(g_dir_saved), "%s", g_dir);
	snprintf(g_dir, sizeof(g_dir), "%s", dir);
	return g_dir_saved;
}

static void
g_dir_restore(const char* saved)
{
	snprintf(g_dir, sizeof(g_dir), "%s", saved);
}
static int g_shmid = -1;

//==========================================================
// Helpers.
//

static uLong
crc_chunked(const void* buf, size_t len)
{
	uLong crc = crc32(0L, Z_NULL, 0);
	const Bytef* p = buf;

	while (len != 0) {
		uInt n = len > GiB ? (uInt)GiB : (uInt)len;

		crc = crc32(crc, p, n);
		p += n;
		len -= n;
	}

	return crc;
}

// Anonymous, lazily-allocated buffer, followed by an inaccessible guard page.
static uint8_t*
map_anon(size_t len)
{
	size_t pg = (size_t)sysconf(_SC_PAGESIZE);
	size_t rounded = (len + pg - 1) / pg * pg;
	uint8_t* p = mmap(NULL, rounded + pg, PROT_READ | PROT_WRITE,
			MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);

	if (p == MAP_FAILED) {
		return NULL;
	}

	mprotect(p + rounded, pg, PROT_NONE);

	// Put the end of the buffer right against the guard page.
	return p + (rounded - len);
}

// Restore target backed by a sparse file, so a multi-GiB restore needs disk,
// not RAM. Also followed by a guard page.
static uint8_t*
map_file(const char* name, size_t len)
{
	char path[PATH_MAX + 64];
	snprintf(path, sizeof(path), "%s/%s", g_dir, name);

	int fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0600);

	if (fd < 0 || ftruncate(fd, (off_t)len) != 0) {
		return NULL;
	}

	size_t pg = (size_t)sysconf(_SC_PAGESIZE);
	size_t rounded = (len + pg - 1) / pg * pg;
	uint8_t* area = mmap(NULL, rounded + pg, PROT_NONE,
			MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);

	if (area == MAP_FAILED) {
		return NULL;
	}

	if (mmap(area, rounded, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_FIXED,
			fd, 0) == MAP_FAILED) {
		return NULL;
	}

	close(fd);
	unlink(path);

	return area; // len is page-aligned in every case that uses this
}

static void
put_marker(uint8_t* buf, size_t off, uint32_t tag)
{
	memcpy(buf + off, &tag, sizeof(tag));
}

static bool
has_marker(const uint8_t* buf, size_t off, uint32_t tag)
{
	return memcmp(buf + off, &tag, sizeof(tag)) == 0;
}

static int
open_new(const char* name)
{
	char path[PATH_MAX + 64];
	snprintf(path, sizeof(path), "%s/%s", g_dir, name);
	return open(path, O_RDWR | O_CREAT | O_TRUNC, 0600);
}

static int
open_existing(const char* name)
{
	char path[PATH_MAX + 64];
	snprintf(path, sizeof(path), "%s/%s", g_dir, name);
	return open(path, O_RDONLY);
}

static off_t
file_size(const char* name)
{
	char path[PATH_MAX + 64];
	struct stat st;
	snprintf(path, sizeof(path), "%s/%s", g_dir, name);
	return stat(path, &st) == 0 ? st.st_size : -1;
}

// Write a compressed segment file by hand: an asmt header claiming hdr_segsz,
// followed by a gzip stream of data[0 .. len). This is how files written by an
// affected asmt look (hdr_segsz = real segment size, len = size mod 4 GiB).
static bool
craft_file(const char* name, size_t hdr_segsz, const void* data, size_t len)
{
	int fd = open_new(name);

	if (fd < 0) {
		return false;
	}

	z_stream zs = { 0 };

	if (deflateInit2(&zs, Z_BEST_SPEED, Z_DEFLATED, 15 + 16, 9,
			Z_DEFAULT_STRATEGY) != Z_OK) {
		return false;
	}

	size_t cap = deflateBound(&zs, (uLong)len) + 64;
	uint8_t* out = malloc(cap);

	zs.next_in = (Bytef*)data;
	zs.avail_in = (uInt)len;
	zs.next_out = out;
	zs.avail_out = (uInt)cap;

	if (deflate(&zs, Z_FINISH) != Z_STREAM_END) {
		return false;
	}

	as_cmp_t header = { 0 };
	header.magic = CMPHDR_MAG2;
	header.version = CMPHDR_VER;
	header.segsz = hdr_segsz;
	header.crc32 = zs.adler;

	bool ok = write(fd, &header, CMPHDR_LEN) == (ssize_t)CMPHDR_LEN
			&& write(fd, out, zs.total_out) == (ssize_t)zs.total_out;

	deflateEnd(&zs);
	free(out);
	close(fd);

	return ok;
}

//==========================================================
// Test cases. Each returns true on pass and prints its own diagnostics.
//

// Compress a segment of segsz bytes with markers spread across it (including
// either side of every 4 GiB boundary), restore it, and check the file size,
// the markers and the crc32 of the whole restored segment.
static bool
roundtrip(size_t segsz)
{
	uint8_t* src = map_anon(segsz);

	if (src == NULL) {
		printf("  cannot map %zu-byte source\n", segsz);
		return false;
	}

	size_t offs[16];
	int n_offs = 0;

	offs[n_offs++] = 0;
	offs[n_offs++] = DATA_NAMESPACE_OFF + NAMESPACE_LEN;
	offs[n_offs++] = segsz / 2;
	offs[n_offs++] = segsz - sizeof(uint32_t);

	for (size_t b = (size_t)4 * GiB; b < segsz; b += (size_t)4 * GiB) {
		offs[n_offs++] = b - sizeof(uint32_t);
		offs[n_offs++] = b;
	}

	for (int i = 0; i < n_offs; i++) {
		put_marker(src, offs[i], 0xA5000000u | (uint32_t)i);
	}

	uLong want_crc = crc_chunked(src, segsz);

	// Compress.

	g_crc32 = true;
	uLong wcrc = crc32(0L, Z_NULL, 0);
	int fd = open_new("rt.dat.gz");

	if (!zwrite_file(fd, src, segsz, 0600, getuid(), getgid(), &wcrc)) {
		printf("  zwrite_file failed\n");
		return false;
	}

	close(fd);

	off_t fsz = file_size("rt.dat.gz");

	printf("  segment %zu bytes -> file %lld bytes\n", segsz, (long long)fsz);

	if (fsz <= 44) {
		printf("  file is an empty stream\n");
		return false;
	}

	if (wcrc != want_crc) {
		printf("  write crc32 %08lx != segment crc32 %08lx\n", wcrc, want_crc);
		return false;
	}

	// Restore.

	uint8_t* dst = map_file("rt.restore", segsz);

	if (dst == NULL) {
		printf("  cannot map %zu-byte restore target\n", segsz);
		return false;
	}

	uLong rcrc = crc32(0L, Z_NULL, 0);
	fd = open_existing("rt.dat.gz");

	bool ok = zread_file(fd, dst, (size_t)fsz, segsz, g_shmid, 0600, getuid(),
			getgid(), &rcrc);

	close(fd);

	if (!ok) {
		printf("  zread_file failed\n");
		return false;
	}

	for (int i = 0; i < n_offs; i++) {
		if (!has_marker(dst, offs[i], 0xA5000000u | (uint32_t)i)) {
			printf("  marker at offset %zu missing after restore\n", offs[i]);
			return false;
		}
	}

	uLong got_crc = crc_chunked(dst, segsz);

	if (got_crc != want_crc) {
		printf("  restored crc32 %08lx != original %08lx\n", got_crc, want_crc);
		return false;
	}

	printf("  restored segment matches (crc32 %08lx, %d markers)\n", got_crc,
			n_offs);
	return true;
}

static bool
t_small(void)
{
	return roundtrip(8 * MiB);
}

static bool
t_exact_4g(void)
{
	return roundtrip((size_t)4 * GiB);
}

static bool
t_over_4g(void)
{
	return roundtrip((size_t)4 * GiB + 8 * MiB);
}

// A file as written by an affected asmt for an exact-4 GiB segment: header
// says 4 GiB, stream is empty (44 bytes). Restore must refuse it.
static bool
t_restore_rejects_empty_stream(void)
{
	size_t segsz = (size_t)4 * GiB;

	if (!craft_file("empty.dat.gz", segsz, "", 0)) {
		return false;
	}

	printf("  crafted file %lld bytes\n", (long long)file_size("empty.dat.gz"));

	uint8_t* dst = map_anon(segsz);
	uLong crc = 0;
	int fd = open_existing("empty.dat.gz");
	bool ok = zread_file(fd, dst, 44, segsz, g_shmid, 0600, getuid(), getgid(),
			&crc);

	close(fd);

	if (ok) {
		printf("  zread_file accepted an empty stream for a 4 GiB segment\n");
		return false;
	}

	return true;
}

// A file as written by an affected asmt for a 4 GiB + 1 MiB segment: the
// stream holds only the first 1 MiB. Restore must refuse it.
static bool
t_restore_rejects_short_stream(void)
{
	size_t segsz = (size_t)4 * GiB + MiB;
	uint8_t* data = calloc(1, MiB);

	memset(data, 0x5A, MiB);

	if (!craft_file("short.dat.gz", segsz, data, MiB)) {
		return false;
	}

	uint8_t* dst = map_anon(segsz);
	uLong crc = 0;
	int fd = open_existing("short.dat.gz");
	bool ok = zread_file(fd, dst, (size_t)file_size("short.dat.gz"), segsz,
			g_shmid, 0600, getuid(), getgid(), &crc);

	close(fd);

	if (ok) {
		printf("  zread_file accepted 1 MiB of data for a 4 GiB + 1 MiB"
				" segment\n");
		return false;
	}

	return true;
}

// A stream holding more than the segment: restore must refuse it, and must not
// write past the end of the segment (the guard page turns that into a crash).
static bool
t_restore_rejects_long_stream(void)
{
	size_t segsz = MiB;
	uint8_t* data = calloc(1, 2 * MiB);

	memset(data, 0x3C, 2 * MiB);

	if (!craft_file("long.dat.gz", segsz, data, 2 * MiB)) {
		return false;
	}

	uint8_t* dst = map_anon(segsz);
	uLong crc = 0;
	int fd = open_existing("long.dat.gz");
	bool ok = zread_file(fd, dst, (size_t)file_size("long.dat.gz"), segsz,
			g_shmid, 0600, getuid(), getgid(), &crc);

	close(fd);

	if (ok) {
		printf("  zread_file accepted 2 MiB of data for a 1 MiB segment\n");
		return false;
	}

	return true;
}

// get_file_nsnm_compressed() on a good file returns its name; on an empty
// stream read straight after it, it must not return that earlier name.
static bool
t_name_of_empty_stream(void)
{
	g_pathdir = g_dir;

	uint8_t seg[4096] = { 0 };

	memcpy(seg + DATA_NAMESPACE_OFF, "testns", 6);

	// Data segment keys: class 0xad, instance 0, nsid 4 then 5.
	if (!craft_file("ad004000.dat.gz", sizeof(seg), seg, sizeof(seg))
			|| !craft_file("ad005000.dat.gz", (size_t)4 * GiB, "", 0)) {
		return false;
	}

	char* first = get_file_nsnm_compressed((key_t)0xad004000);
	char* second = get_file_nsnm_compressed((key_t)0xad005000);

	printf("  ad004000 -> %s, ad005000 (empty) -> %s\n",
			first ? first : "(none)", second ? second : "(none)");

	bool ok = first != NULL && strcmp(first, "testns") == 0 && second == NULL;

	char path[PATH_MAX + 64];
	snprintf(path, sizeof(path), "%s/ad004000.dat.gz", g_dir);
	unlink(path);
	return ok;
}

// An uncompressed segment file shorter than its segment (e.g. a copy cut
// short): restore must fail, not spin forever on pread(2) returning 0. The
// runner's alarm turns a hang into a failure.
static bool
t_restore_rejects_short_plain_file(void)
{
	size_t segsz = 2 * MiB;
	uint8_t* data = calloc(1, MiB);
	int fd = open_new("plain.dat");

	if (fd < 0 || write(fd, data, MiB) != (ssize_t)MiB) {
		return false;
	}

	close(fd);

	uint8_t* dst = map_anon(segsz);
	uLong crc = 0;

	fd = open_existing("plain.dat");

	bool ok = pread_file(fd, dst, segsz, g_shmid, 0600, getuid(), getgid(),
			&crc);

	close(fd);

	if (ok) {
		printf("  pread_file accepted a 1 MiB file for a 2 MiB segment\n");
		return false;
	}

	return true;
}

// A stream cut just before its gzip trailer: every data byte is there, so the
// segment fills exactly, but the stream never ends. Restore must refuse it.
static bool
t_restore_rejects_missing_trailer(void)
{
	size_t segsz = MiB;
	uint8_t* data = calloc(1, segsz);

	memset(data, 0x7E, segsz);

	if (!craft_file("notrailer.dat.gz", segsz, data, segsz)) {
		return false;
	}

	char path[PATH_MAX + 64];
	snprintf(path, sizeof(path), "%s/notrailer.dat.gz", g_dir);

	off_t full = file_size("notrailer.dat.gz");

	if (truncate(path, full - 8) != 0) { // gzip trailer: crc32 + isize
		return false;
	}

	uint8_t* dst = map_anon(segsz);
	uLong crc = 0;
	int fd = open_existing("notrailer.dat.gz");
	bool ok = zread_file(fd, dst, (size_t)(full - 8), segsz, g_shmid, 0600,
			getuid(), getgid(), &crc);

	close(fd);

	if (ok) {
		printf("  zread_file accepted a stream with no gzip trailer\n");
		return false;
	}

	return true;
}

// Restore by namespace with no base files (orphaned data stages): a data file
// with no readable name that shares the namespace id of the named files being
// restored must fail the restore, not be skipped while the rest restore.
static bool
orphan_restore(bool with_unnamed)
{
	char dir[PATH_MAX + 64];
	snprintf(dir, sizeof(dir), "%s/orphan%d", g_dir, with_unnamed ? 1 : 0);

	if (mkdir(dir, 0700) != 0) {
		return false;
	}

	char* saved_dir = g_dir_override(dir);

	uint8_t seg[4096] = { 0 };

	memcpy(seg + DATA_NAMESPACE_OFF, "testns", 6);

	bool ok = craft_file("ad005000.dat.gz", sizeof(seg), seg, sizeof(seg));

	if (ok && with_unnamed) {
		ok = craft_file("ad005001.dat.gz", (size_t)4 * GiB, "", 0);
	}

	g_dir_restore(saved_dir);

	if (!ok) {
		return false;
	}

	g_pathdir = dir;
	g_nsnm = "testns";
	g_inst = 0;
	g_analyze = true;

	return analyze_restore();
}

static bool
t_orphan_restore_fails_on_unnamed_stripe(void)
{
	bool control = orphan_restore(false);
	bool with_unnamed = orphan_restore(true);

	printf("  named stripe only -> %s; plus unnamed stripe, same nsid -> %s\n",
			control ? "ok" : "failed", with_unnamed ? "ok" : "failed");

	return control && !with_unnamed;
}

//==========================================================
// Runner.
//

typedef struct {
	const char* name;
	bool (*fn)(void);
} test_t;

static const test_t TESTS[] = {
	{ "roundtrip 8 MiB", t_small },
	{ "roundtrip exactly 4 GiB", t_exact_4g },
	{ "roundtrip 4 GiB + 8 MiB", t_over_4g },
	{ "restore rejects empty stream (4 GiB header)", t_restore_rejects_empty_stream },
	{ "restore rejects short stream (4 GiB + 1 MiB header)", t_restore_rejects_short_stream },
	{ "restore rejects stream longer than segment", t_restore_rejects_long_stream },
	{ "empty stream has no namespace name", t_name_of_empty_stream },
	{ "restore rejects short uncompressed file", t_restore_rejects_short_plain_file },
	{ "restore rejects stream with no gzip trailer", t_restore_rejects_missing_trailer },
	{ "orphan restore fails on an unnamed stripe", t_orphan_restore_fails_on_unnamed_stripe },
};

int
main(int argc, char* argv[])
{
	const char* tmp = getenv("TMPDIR");
	snprintf(g_dir, sizeof(g_dir), "%s/asmt_zfile_XXXXXX", tmp ? tmp : "/tmp");

	if (mkdtemp(g_dir) == NULL) {
		perror("mkdtemp");
		return 2;
	}

	g_shmid = shmget(IPC_PRIVATE, 4096, IPC_CREAT | 0600);

	if (g_shmid < 0) {
		perror("shmget");
		return 2;
	}

	g_verbose = true;
	setvbuf(stdout, NULL, _IONBF, 0);

	bool full = argc > 1 && strcmp(argv[1], "--full") == 0;
	int n = (int)(sizeof(TESTS) / sizeof(TESTS[0]));
	int failures = 0, run = 0;

	printf("compressed segment file tests (dir %s)\n", g_dir);

	for (int i = 0; i < n; i++) {
		if (!full && (TESTS[i].fn == t_exact_4g || TESTS[i].fn == t_over_4g)) {
			printf("skip  %s (needs --full)\n", TESTS[i].name);
			continue;
		}

		printf("----  %s\n", TESTS[i].name);
		run++;

		pid_t pid = fork();

		if (pid == 0) {
			alarm(120); // a hang (e.g. a read loop that never ends) fails
			_exit(TESTS[i].fn() ? 0 : 1);
		}

		int status;
		waitpid(pid, &status, 0);

		bool pass = WIFEXITED(status) && WEXITSTATUS(status) == 0;

		if (WIFSIGNALED(status)) {
			printf("  child killed by signal %d\n", WTERMSIG(status));
		}

		printf("%s  %s\n", pass ? "ok  " : "FAIL", TESTS[i].name);
		failures += pass ? 0 : 1;
	}

	shmctl(g_shmid, IPC_RMID, NULL);

	char cmd[PATH_MAX + 16];
	snprintf(cmd, sizeof(cmd), "rm -rf '%s'", g_dir);
	if (system(cmd) != 0) {
		printf("could not remove %s\n", g_dir);
	}

	printf("\n%d/%d tests passed\n", run - failures, run);

	return failures == 0 ? 0 : 1;
}
