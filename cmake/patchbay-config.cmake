#[[
resolve the installed library's threading dependency and load its exported
target so a host can link patchbay with find_package.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
]]

include(CMakeFindDependencyMacro)
find_dependency(Threads)

include("${CMAKE_CURRENT_LIST_DIR}/patchbay-targets.cmake")

foreach(component IN LISTS patchbay_FIND_COMPONENTS)
    set(patchbay_${component}_FOUND FALSE)
    if(component STREQUAL "cluster" AND
       EXISTS "${CMAKE_CURRENT_LIST_DIR}/patchbay-cluster-targets.cmake")
        include("${CMAKE_CURRENT_LIST_DIR}/patchbay-cluster-dependencies.cmake")
        include("${CMAKE_CURRENT_LIST_DIR}/patchbay-cluster-targets.cmake")
        set(patchbay_cluster_FOUND TRUE)
    endif()
    if(component STREQUAL "anonymity" AND
       EXISTS "${CMAKE_CURRENT_LIST_DIR}/patchbay-anonymity-targets.cmake")
        find_package(unofficial-sodium QUIET CONFIG)
        find_package(OpenSSL 3.5 QUIET COMPONENTS Crypto)
        if(TARGET unofficial-sodium::sodium AND OpenSSL_FOUND)
            include("${CMAKE_CURRENT_LIST_DIR}/patchbay-anonymity-targets.cmake")
            set(patchbay_anonymity_FOUND TRUE)
        elseif(patchbay_FIND_REQUIRED_anonymity)
            set(patchbay_FOUND FALSE)
            set(patchbay_NOT_FOUND_MESSAGE "Patchbay anonymity component requires libsodium and OpenSSL 3.5 or newer")
            return()
        endif()
    endif()
    if(patchbay_FIND_REQUIRED_${component} AND NOT patchbay_${component}_FOUND)
        set(patchbay_FOUND FALSE)
        set(patchbay_NOT_FOUND_MESSAGE "Patchbay component '${component}' was not installed")
    endif()
endforeach()
