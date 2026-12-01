# Makes asmt (Aerospike shared memory tool).

ARCH = $(shell uname -m)
OS = $(shell build/os_version)

CC = gcc

ifeq ($(ARCH), x86_64)
	CFLAGS = -march=nocona
else ifeq ($(ARCH), aarch64)
	CFLAGS = -mcpu=neoverse-n1
ifeq ($(OS), ubuntu18.04)
	CC =gcc-9
endif

else
	$(error unhandled arch "$(ARCH)")
endif

DIR_TARGET = target
DIST_DIR = dist
DIR_OBJ = $(DIR_TARGET)/obj
DIR_BIN = $(DIR_TARGET)/bin
DIR_RPM = pkg/rpm/RPMS
DIR_DEB = pkg/deb/DEBS

SRC_DIRS = src
OBJ_DIRS = $(SRC_DIRS:%=$(DIR_OBJ)/%)

ASMT_SRC = asmt.c hardware.c

ASMT_SOURCES = $(ASMT_SRC:%=src/%)

ASMT_OBJECTS = $(ASMT_SOURCES:%.c=$(DIR_OBJ)/%.o)

ASMT_BINARY = $(DIR_BIN)/asmt

ALL_OBJECTS = $(ASMT_OBJECTS)
ALL_DEPENDENCIES = $(ALL_OBJECTS:%.o=%.d)

MAKE = make
#CC = gcc
CFLAGS += -g -fno-common -std=gnu99 -D_REENTRANT -D_FILE_OFFSET_BITS=64 -Wall -Wextra -O3
CFLAGS += -D_GNU_SOURCE -MMD
LDFLAGS = $(CFLAGS)
INCLUDES = -Isrc -I/usr/include
#LIBRARIES = -Wl,-Bstatic -lz -Wl,-Bdynamic -lpthread -lrt
LIBRARIES = -lz -lpthread -lrt

default: all

all: asmt

target_dir:
	@/bin/mkdir -p $(DIR_BIN) $(OBJ_DIRS)

asmt: target_dir $(ASMT_OBJECTS)
	@echo "Linking $(ASMT_BINARY)"
	$(CC) $(LDFLAGS) -o $(ASMT_BINARY) $(ASMT_OBJECTS) $(LIBRARIES)

# Unit tests. The test includes asmt.c to reach its static functions, so it
# only needs hardware.o (and the same libraries) to link.
ASMT_TEST_BINARY = $(DIR_BIN)/asmt_test
# The compressed-file test skips its two 4 GiB round trips by default.
# ZFILE_TEST_ARGS=--full runs them: about 4.3 GiB free under TMPDIR (or /tmp,
# which is RAM if it is a tmpfs) and about 20 seconds.
ASMT_ZFILE_TEST_BINARY = $(DIR_BIN)/asmt_zfile_test
ZFILE_TEST_ARGS ?=
HARDWARE_OBJECT = $(DIR_OBJ)/src/hardware.o

.PHONY: test
test: target_dir $(HARDWARE_OBJECT)
	@echo "Building $(ASMT_TEST_BINARY)"
	$(CC) $(CFLAGS) -o $(ASMT_TEST_BINARY) $(INCLUDES) \
		tests/test_validate_file_name.c $(HARDWARE_OBJECT) $(LIBRARIES)
	$(CC) $(CFLAGS) -o $(ASMT_ZFILE_TEST_BINARY) $(INCLUDES) \
		tests/test_zfile.c $(HARDWARE_OBJECT) $(LIBRARIES)
	@echo "Running $(ASMT_TEST_BINARY)"
	./$(ASMT_TEST_BINARY)
	@echo "Running $(ASMT_ZFILE_TEST_BINARY) $(ZFILE_TEST_ARGS)"
	./$(ASMT_ZFILE_TEST_BINARY) $(ZFILE_TEST_ARGS)

.PHONY: rpm
rpm:
	$(MAKE) -f pkg/Makefile.rpm

.PHONY: deb
deb:
	$(MAKE) -f pkg/Makefile.deb

# For now we only clean everything.
.PHONY: clean
clean:
	/bin/rm -rf $(DIR_TARGET)
	/bin/rm -rf  $(DIR_RPM)
	/bin/rm -rf  $(DIR_DEB)
	/bin/rm -rf $(DIST_DIR)

-include $(ALL_DEPENDENCIES)

$(DIR_OBJ)/%.o: %.c
	@echo "Building $@"
	$(CC) $(CFLAGS) -o $@ -c $(INCLUDES) $<

