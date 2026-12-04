#[[
resolve the installed library's threading dependency and load its exported
target so a host can link patchbay with find_package.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
]]

include(CMakeFindDependencyMacro)
find_dependency(Threads)

include("${CMAKE_CURRENT_LIST_DIR}/patchbay-targets.cmake")
