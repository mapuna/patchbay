# Build Dependencies

Patchbay requires CMake 3.20 or newer and a C++20 compiler and standard library. The library currently requires zero third-party packages. [CMake downloads](https://cmake.org/download/)

| Platform | Tools to Install | Verification |
| --- | --- | --- |
| Linux | GCC with C++ support (`g++`), the matching C++ standard library headers, and Make. [GCC C++ support](https://gcc.gnu.org/projects/cxx-status.html) | Built and tested with GCC 13.3 and CMake 4.5.1 on Ubuntu. |
| Windows 11 and Windows Server | MSVC Build Tools with the **Desktop development with C++** workload, including a Windows SDK. [Microsoft installation guide](https://learn.microsoft.com/en-us/cpp/build/vscpp-step-0-installation?view=msvc-170) | Windows build and runtime checks are pending. |
| macOS | Xcode or the Command Line Tools for Xcode, using a version supported on your macOS release. Apple lists C++20 library support by Xcode version. [Command Line Tools](https://developer.apple.com/documentation/xcode/installing-the-command-line-tools/) · [Apple C++ support](https://developer.apple.com/xcode/cpp/) | macOS build and runtime checks are pending. |

## Centralized vcpkg Toolchain

Set `VCPKG_ROOT` to the path of your centralized vcpkg checkout. Pass its `scripts/buildsystems/vcpkg.cmake` file to CMake when configuring Patchbay. [vcpkg CMake toolchain documentation](https://learn.microsoft.com/en-us/vcpkg/users/buildsystems/cmake-integration)

### Linux and macOS

Run from the repository root with `VCPKG_ROOT` set in your shell. If your checkout is at `$HOME/.local/vcpkg`, set it with `export VCPKG_ROOT="$HOME/.local/vcpkg"`.

```sh
cmake -S . -B build -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake"
cmake --build build
cmake --install build --prefix "$PWD/build/install"
```

### Windows

Run from the repository root in Developer PowerShell for Visual Studio. Set the checkout path with a command such as `$env:VCPKG_ROOT = 'C:\dev\vcpkg'`.

```powershell
cmake -S . -B build "-DCMAKE_TOOLCHAIN_FILE=$env:VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake"
cmake --build build --config Release
cmake --install build --config Release --prefix "$PWD/build/install"
```
