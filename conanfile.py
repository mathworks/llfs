#=##=##=#==#=#==#===#+==#+==========+==+=+=+=+=+=++=+++=+++++=-++++=-+++++++++++
#
# Part of the LLFS Project, under Apache License v2.0.
# See https://www.apache.org/licenses/LICENSE-2.0 for license information.
# SPDX short identifier: Apache-2.0
#
import io, os, platform, shlex, subprocess, sys

from conan import ConanFile
from conan.errors import ConanInvalidConfiguration
from conan.tools.scm import Version
from conan.tools.cmake import (CMake,
                               CMakeDeps,
                               CMakeToolchain,
                               cmake_layout)
from conan.tools.files import copy

from cor_recipe_utils_version import COR_RECIPE_UTILS_VERSION


class LlfsConan(ConanFile):
    name = "llfs"

    #----- --- -- -  -  -   -
    # version is set automatically from Git tags - DO NOT SET IT HERE
    #----- --- -- -  -  -   -

    license = "Apache Public License 2.0"

    author = "The MathWorks, Inc."

    url = "https://github.com/mathworks/llfs"

    description = "Low-Level File System Utilities (C++)"

    python_requires = f"cor_recipe_utils/{COR_RECIPE_UTILS_VERSION}"
    python_requires_extend = "cor_recipe_utils.ConanFileBase"

    settings = "os", "compiler", "build_type", "arch"

    options = {
        "shared": [True, False],
        "package_tests": [False, True],
    }

    default_options = {
        "shared": False,
        "package_tests": True,
    }

    options_description = {
        "shared": "Whether to build as shared library (or static)",
        "package_tests": "Include test binaries in the exported package",
    }

    tool_requires = [
        "cmake/[>=3.20.0 <4]",
        "ninja/[>=1.12.1 <2]",
    ]

    build_policy = "missing"

    exports = [
        "cor.yml",
        "cor_recipe_utils_version.*",
    ]

    exports_sources = [
        "CMakeLists.txt",
        "src/CMakeLists.txt",
        "src/**/*.hpp",
        "src/**/*.h",
        "src/**/*.ipp",
        "src/**/*.cpp",
    ]

    tool_requires = [
        "cmake/[>=3.20.0 <4]",
        "ninja/[>=1.12.1 <2]",
    ]

    _is_header_only = False

    package_id_embed_mode = "full_mode"
    package_id_non_embed_mode = "full_mode"
    package_id_unknown_mode = "full_mode"

    #+++++++++++-+-+--+----- --- -- -  -  -   -

    def configure(self):
        self.options["gtest"].shared = False
        self.options["boost"].shared = False
        self.options["boost"].without_test = True
        self.options["batteries"].with_glog = True
        self.options["batteries"].header_only = False


    def requirements(self):
        VISIBLE = self.cor.VISIBLE
        OVERRIDE = self.cor.OVERRIDE

        self.requires("batteries/[>=0.71.1 <1]", **VISIBLE)
        self.requires("boost/[>=1.88.0 <2]", **VISIBLE)
        self.requires("cli11/[>=2.5.0 <3]", **VISIBLE)
        self.requires("glog/[>=0.7.1 <1]", **VISIBLE)
        self.requires("libbacktrace/[>=cci.20210118]", **VISIBLE)
        self.requires("openssl/[>=3.6.0 <4]", **VISIBLE)
        self.requires("xxhash/[>=0.8.3 <1]", **VISIBLE)
        self.requires("zlib/[>=1.3.1 <2]")

        self.test_requires("gtest/[>=1.16.0 <2]")

        if self.settings.os == "Linux":
            self.requires("liburing/[>=2.11 <3]", **VISIBLE)
            self.requires("libfuse/[>=3.16.2 <4]", **VISIBLE)
            self.requires("libunwind/[>=1.8.1 <2]", **VISIBLE)

    #+++++++++++-+-+--+----- --- -- -  -  -   -

    def set_version(self):
        self.cor.set_version_from_git_tags(self)

    def layout(self):
        self.cor.layout_cmake_unified_src(self)
        self.cpp.build.libdirs += ['src']
        if not self._is_header_only:
            self.cpp.build.libs += ['llfs']

    def generate(self):
        self.cor.generate_cmake_default(self)

    def build(self):
        #self.cor.build_cmake_default(self)
        cmake = CMake(self)
        cmake.configure()
        cmake._build(env=["conanbuild"])

    def package(self):
        self.cor.package_cmake_install(self)

        if self.options.package_tests:
            src_build = self.build_folder
            dst_bin = os.path.join(self.package_folder, "bin")
            exe_ext = '.exe' if self.settings.os == 'Windows' else ''
            for pattern in [f'*_Test{exe_ext}', f'*_Benchmark{exe_ext}']:
                copy(self, pattern, src=src_build, dst=dst_bin, keep_path=False)


    def package_info(self):
        #----- --- -- -  -  -   -
        # TODO [tastolfi 2026-12-02] FIX:
        #self.cor.package_info_lib_default(self)
        #
        if hasattr(self, "_get_cxx_flags"):
            # pylint: disable=protected-access
            self.cpp_info.cxxflags = list(self._get_cxx_flags())

        self.cpp_info.names["pkg_config"] = self.name

        if self.settings.os == 'Linux':
            # In order properly resolve names for stack traces, we must link 'dl'
            #
            self.cpp_info.system_libs = ["dl"]

        self.cpp_info.libs = [self.name]
        #
        #----- --- -- -  -  -   -

        if self.settings.compiler == 'msvc':
            self.cpp_info.cflags += ['-D_ENABLE_EXTENDED_ALIGNED_STORAGE']
            self.cpp_info.cxxflags += ['-D_ENABLE_EXTENDED_ALIGNED_STORAGE']


    def package_id(self):
        self.cor.package_id_lib_default(self)

    #+++++++++++-+-+--+----- --- -- -  -  -   -

    def validate_build(self):
        if self.settings.compiler == "gcc" and self.settings.os == "Linux":
            out_capture = io.StringIO()
            from_conf = self.conf.get('tools.build:compiler_executables')
            cc_name = (
                self.buildenv.vars(self).get('CC') or
                self.buildenv.vars(self).get('CXX') or
                os.getenv('CC') or
                os.getenv('CXX') or
                (from_conf and from_conf.get('cpp')) or
                'gcc'
            )
            self.run(shlex.join([cc_name, '-dumpversion']), stdout=out_capture, shell=True)
            actual_compiler_version = Version(out_capture.getvalue().strip())
            profile_compiler_version = Version(str(self.settings.compiler.version))

            if profile_compiler_version.major != actual_compiler_version.major:
                raise ConanInvalidConfiguration(f"Compiler version mismatch: actual={actual_compiler_version}"
                                                f", expected={profile_compiler_version}")

    #+++++++++++-+-+--+----- --- -- -  -  -   -
