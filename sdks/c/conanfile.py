import os
import platform
import shutil

from conan import ConanFile
from conan.errors import ConanInvalidConfiguration
from conan.tools.files import copy, get

required_conan_version = ">=2.0"


class SerengetiConan(ConanFile):
    name = "serengeti"
    license = "Apache-2.0"
    url = "https://github.com/rodneyosodo/serengeti"
    homepage = "https://github.com/rodneyosodo/serengeti"
    description = "Embeddable MQTT 3.1.1 and 5.0 broker"
    topics = ("mqtt", "broker", "embedded", "iot", "messaging")
    package_type = "library"
    settings = "os", "arch", "compiler", "build_type"
    version = "0.7.1"
    options = {"shared": [True, False], "fPIC": [True, False]}
    default_options = {"shared": True, "fPIC": True}

    def source(self):
        local_source = os.environ.get("SERENGETI_SOURCE_DIR")
        if local_source:
            local_source = os.path.abspath(local_source)
            if not os.path.isfile(os.path.join(local_source, "Cargo.toml")):
                raise ConanInvalidConfiguration(
                    f"SERENGETI_SOURCE_DIR={local_source} does not contain Cargo.toml"
                )
            shutil.copytree(
                local_source,
                self.source_folder,
                dirs_exist_ok=True,
                ignore=shutil.ignore_patterns(
                    ".git", "target", "docs", "benchmark", "node_modules", ".next"
                ),
            )
            return
        url = (
            "https://github.com/rodneyosodo/serengeti/archive/refs/tags/"
            f"v{self.version}.tar.gz"
        )
        self.output.info(f"Downloading Serengeti source from {url}")
        get(self, url=url, destination=self.source_folder, strip_root=True)

    def _host_arch(self):
        machine = platform.machine().lower()
        return {
            "x86_64": "x86_64",
            "amd64": "x86_64",
            "aarch64": "armv8",
            "arm64": "armv8",
        }.get(machine, machine)

    def validate(self):
        if shutil.which("cargo") is None:
            raise ConanInvalidConfiguration(
                "Serengeti builds its C ABI with Rust; install Rust 1.100+ "
                "(cargo) in the build environment"
            )
        if str(self.settings.arch) != self._host_arch():
            raise ConanInvalidConfiguration(
                f"this recipe builds for the host architecture ({self._host_arch()}); "
                f"cross-building to {self.settings.arch} is not supported"
            )
        if self.settings.os not in ("Linux", "Macos", "Windows"):
            raise ConanInvalidConfiguration(f"unsupported OS: {self.settings.os}")

    def build(self):
        target_dir = os.path.join(self.build_folder, "cargo-target")
        manifest = os.path.join(self.source_folder, "Cargo.toml")
        self.run(
            f'cargo build --release --locked --manifest-path "{manifest}" '
            f'--target-dir "{target_dir}" -p serengeti-ffi'
        )

    def package(self):
        copy(
            self,
            "serengeti.h",
            src=os.path.join(self.source_folder, "sdks", "c", "include"),
            dst=os.path.join(self.package_folder, "include"),
        )
        copy(
            self,
            "LICENSE",
            src=self.source_folder,
            dst=os.path.join(self.package_folder, "licenses"),
        )
        release = os.path.join(self.build_folder, "cargo-target", "release")
        lib_dir = os.path.join(self.package_folder, "lib")
        os.makedirs(lib_dir, exist_ok=True)

        if self.settings.os == "Windows":
            if self.options.shared:
                names = ["serengeti.dll", "serengeti.dll.lib"]
                if not os.path.exists(os.path.join(release, "serengeti.dll.lib")):
                    names = ["serengeti.dll", "serengeti.lib"]
            else:
                names = ["serengeti.lib"]
        elif self.settings.os == "Macos":
            names = (
                ["libserengeti.dylib"]
                if self.options.shared
                else ["libserengeti.a"]
            )
        else:
            names = (
                ["libserengeti.so"]
                if self.options.shared
                else ["libserengeti.a"]
            )

        for name in names:
            src = os.path.join(release, name)
            if not os.path.exists(src):
                raise ConanInvalidConfiguration(
                    f"expected build output not found: {src}"
                )
            shutil.copy2(src, os.path.join(lib_dir, name))

        if self.settings.os == "Macos" and self.options.shared:
            dylib = os.path.join(lib_dir, "libserengeti.dylib")
            self.run(f'install_name_tool -id "@rpath/libserengeti.dylib" "{dylib}"')
            self.run(f'codesign --force --sign - "{dylib}"')

    def package_info(self):
        self.cpp_info.includedirs = ["include"]
        self.cpp_info.libdirs = ["lib"]
        self.cpp_info.libs = ["serengeti"]
        if not self.options.shared:
            if self.settings.os == "Linux":
                self.cpp_info.system_libs = ["dl", "pthread", "m"]
            elif self.settings.os == "Macos":
                self.cpp_info.system_libs = ["pthread", "m"]
            elif self.settings.os == "Windows":
                self.cpp_info.system_libs = [
                    "ws2_32",
                    "userenv",
                    "ntdll",
                    "bcrypt",
                    "advapi32",
                ]
