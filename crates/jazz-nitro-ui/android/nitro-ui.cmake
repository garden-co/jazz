# Jazz's shared foreground host and Rust relay, staged from crates/jazz-rn by
# scripts/stage.mjs (see README). NitroUI links this module statically into its
# runtime library.
set(JAZZ_NITRO_UI_DIR "${CMAKE_CURRENT_LIST_DIR}/..")
set(JAZZ_NATIVE_RELAY_ARCHIVE "${JAZZ_NITRO_UI_DIR}/android/jniLibs/${ANDROID_ABI}/libjazz_native_relay.a")
if(NOT EXISTS "${JAZZ_NATIVE_RELAY_ARCHIVE}" OR NOT EXISTS "${JAZZ_NITRO_UI_DIR}/native/foreground-runtime.cpp")
  message(FATAL_ERROR "jazz-nitro-ui has no staged Jazz relay for ${ANDROID_ABI}. Build it with `pnpm --filter jazz-rn build:relay:android` and stage it with `pnpm --filter jazz-nitro-ui stage`.")
endif()

target_sources(JazzNitroUI PRIVATE "${JAZZ_NITRO_UI_DIR}/native/foreground-runtime.cpp")
target_include_directories(JazzNitroUI PRIVATE
  "${JAZZ_NITRO_UI_DIR}/cpp/include"
  "${JAZZ_NITRO_UI_DIR}/native"
  "${JAZZ_NITRO_UI_DIR}/native/include"
)

add_library(jazz_native_relay STATIC IMPORTED)
set_target_properties(jazz_native_relay PROPERTIES IMPORTED_LOCATION
  "${JAZZ_NATIVE_RELAY_ARCHIVE}")
target_link_libraries(JazzNitroUI jazz_native_relay log)
