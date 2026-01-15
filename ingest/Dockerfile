# Build from the repository root: docker build -f ingest/Dockerfile .
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY internal ./internal
COPY ingest ./ingest
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ingest ./ingest

FROM alpine:3.21
COPY --from=build /out/ingest /usr/local/bin/ingest
USER nobody
EXPOSE 8080
ENTRYPOINT ["ingest"]
