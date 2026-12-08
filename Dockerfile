FROM golang:1.26-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -o /ledger ./cmd/ledger

FROM build AS test
RUN apt-get update && apt-get install -y --no-install-recommends python3 openssl \
    && rm -rf /var/lib/apt/lists/*
COPY terminal ./terminal
CMD ["go", "test", "-race", "-v", "-count=1", "-timeout=35m", "./..."]

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /archive/projections && chown -R 65532:65532 /archive
COPY --from=build /ledger /usr/local/bin/ledger
USER 65532:65532
ENTRYPOINT ["ledger"]
