# Build from the Luminyra workspace root, so that pier compiles against the
# local libraries listed in go.work rather than published releases:
#
#	make image
#	docker build -f pier/Dockerfile ..        (from the pier directory)
#
# Dockerfile.dockerignore keeps the rest of the workspace out of the context.
FROM golang:1.27.5-trixie@sha256:0927a69e8e51ee2a7c8a9eebd81faf0dc9b363f3192a7e84f8c9b41635565f3c AS build

ARG GOPROXY=https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY}
ENV CGO_ENABLED=0

WORKDIR /src
COPY . .
# Drop the go.work entries whose module is not in the build context, such as
# the private berth: a module of go.work that requires another one by version
# makes Go fetch that version's go.mod, which needs access to its repository.
RUN go work edit $(awk '$1 ~ /^[.][/]/ { print $1 }' go.work | while read -r dir; do [ -f "$dir/go.mod" ] || printf ' -dropuse=%s' "$dir"; done)
WORKDIR /src/pier
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -o /out/pier ./cmd/pier

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5

COPY --from=build /out/pier /pier
USER 65532:65532
EXPOSE 7000/tcp 7001/tcp 8080/tcp 9901/tcp
ENTRYPOINT ["/pier"]
CMD ["-config", "/etc/pier/pier.toml"]
