# Test clients for the Darshan XRDCL module.
#   make XROOTD_PREFIX=/opt/xrootd     if XRootD isn't from spack
CXX ?= g++
XROOTD_PREFIX ?= $(shell spack location -i xrootd)
CXXFLAGS = -Wall -g -std=c++17 -I$(XROOTD_PREFIX)/include/xrootd
LDFLAGS = -L$(XROOTD_PREFIX)/lib -Wl,-rpath,$(XROOTD_PREFIX)/lib
LDLIBS = -lXrdCl

all: simple_client async_client

simple_client: simple_client.cc
	$(CXX) $(CXXFLAGS) -o $@ $< $(LDFLAGS) $(LDLIBS)

async_client: async_client.cc
	$(CXX) $(CXXFLAGS) -o $@ $< $(LDFLAGS) $(LDLIBS)

clean:
	rm -f simple_client async_client

.PHONY: all clean
