# Neither XAR nor XML metadata is part of the ingestion contract. Avoid a
# runtime dependency on the build host's libxml2 ABI.
if(CMAKE_PROJECT_NAME STREQUAL "libarchive")
  set(ENABLE_LIBXML2 OFF CACHE BOOL "" FORCE)
  set(ENABLE_EXPAT OFF CACHE BOOL "" FORCE)
endif()
