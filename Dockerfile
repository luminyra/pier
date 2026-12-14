# Build from the Luminyra workspace root, so that pier compiles against the
# local libraries listed in go.work rather than published releases:
#
#	make image
#	docker build -f pier/Dockerfile ..        (from the pier directory)
#
# Dockerfile.dockerignore keeps the rest of the workspace out of the context.
FROM golang:1.27.5-trixie AS build

ARG GOPROXY=https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY}
ENV CGO_ENABLED=0

WORKDIR /src
COPY . .
WORKDIR /src/pier
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -o /out/pier ./cmd/pier

FROM gcr.io/distroless/static-debian13:nonroot

COPY --from=build /out/pier /pier
USER 65532:65532
EXPOSE 7000/tcp 7001/tcp 8080/tcp 9901/tcp
ENTRYPOINT ["/pier"]
CMD ["-config", "/etc/pier/pier.yaml"]
