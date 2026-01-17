# Build from the repository root: docker build -f consumer/Dockerfile .
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY internal ./internal
COPY generator ./generator
COPY consumer ./consumer
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/consumer ./consumer

FROM alpine:3.21
COPY --from=build /out/consumer /usr/local/bin/consumer
USER nobody
EXPOSE 8081
ENTRYPOINT ["consumer"]
