"""Builds _core against the Arrow C++ library that ships inside pyarrow."""

import sys

import pyarrow as pa
from pybind11.setup_helpers import Pybind11Extension
from setuptools import setup

major = pa.__version__.split(".")[0]
if sys.platform == "win32":
    link = {"libraries": pa.get_libraries()}
    flags = []
elif sys.platform == "darwin":
    link = {"extra_link_args": [f"-larrow.{major}00", f"-larrow_python.{major}00", "-Wl,-rpath,@loader_path/../pyarrow"]}
    flags = ["-O3", "-Wall"]
else:
    # librt holds shm_open on the older glibc that manylinux wheels are built against.
    link = {"extra_link_args": [f"-l:libarrow.so.{major}00", f"-l:libarrow_python.so.{major}00", "-lrt", "-Wl,-rpath,$ORIGIN/../pyarrow"]}
    flags = ["-O3", "-Wall", "-g0"]

core = Pybind11Extension(
    "mcp_arrow._core", ["src/mcp_arrow/_core.cpp"], cxx_std=20,
    include_dirs=[pa.get_include()], library_dirs=pa.get_library_dirs(), **link,
)
core.extra_compile_args += flags
setup(ext_modules=[core])
