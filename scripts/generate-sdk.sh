#!/bin/sh
set -eu

# Pier is a custom binary-frame protocol. Keep this generator deliberately
# boring: it packages the runtime sources that already exist in this
# repository and never invents a service or method facade.

script_directory=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_directory=$(CDPATH= cd -- "${script_directory}/.." && pwd)

: "${SDK_OUTPUT_DIR:?SDK_OUTPUT_DIR is required}"
: "${SDK_TARGET:?SDK_TARGET is required}"

case "${SDK_TARGET}" in
    go|typescript|swift|kotlin)
        ;;
    *)
        echo "unsupported Pier SDK target: ${SDK_TARGET}" >&2
        exit 2
        ;;
esac

target_directory="${SDK_OUTPUT_DIR}/${SDK_TARGET}"
rm -rf "${target_directory}"
mkdir -p "${target_directory}"

write_readme() {
    cat >"${target_directory}/README.md" <<EOF
# Luminyra Pier runtime (${SDK_TARGET})

This package is copied from the existing Pier runtime sources. It implements
the version 1 binary frame, authentication and refresh control frames,
heartbeat handling, generic request/response and push delivery, and close and
error decoding.

Pier payloads are opaque to the gateway. This package therefore exposes only
the runtime and generic byte-payload operations. It does not contain generated
business service methods or typed payload models. Define those models in the
application that owns the corresponding Pier command.

The Pier service manifest declares TCP and WebSocket server transports. The
client sources currently present here provide WebSocket adapters for the
TypeScript, Swift, and Kotlin targets. No TCP client adapter is synthesized by
this script, and the Go target is the protocol/API contract rather than a
WebSocket client.
EOF
}

case "${SDK_TARGET}" in
    go)
        mkdir -p "${target_directory}/pier"
        cp "${repository_directory}/api/pier.go" "${target_directory}/pier/pier.go"
        ;;
    typescript)
        mkdir -p "${target_directory}/src"
        cp "${repository_directory}"/sdk/typescript/src/*.ts "${target_directory}/src/"
        ;;
    swift)
        mkdir -p "${target_directory}/Sources/LuminyraPier"
        cp "${repository_directory}"/sdk/swift/Sources/LuminyraPier/*.swift \
            "${target_directory}/Sources/LuminyraPier/"
        ;;
    kotlin)
        for source_set in commonMain javaMain iosMain; do
            sources="src/${source_set}/kotlin/dev/luminyra/pier"
            mkdir -p "${target_directory}/${sources}"
            cp "${repository_directory}/sdk/kotlin/${sources}"/*.kt "${target_directory}/${sources}/"
        done
        ;;
esac

write_readme
