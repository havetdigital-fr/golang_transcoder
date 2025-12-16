# syntax=docker/dockerfile:1

FROM golang:1.22-bookworm AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . ./
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/gpu-transcoder ./cmd/gpu-transcoder

FROM ubuntu:22.04
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates ffmpeg pciutils && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/gpu-transcoder /usr/local/bin/gpu-transcoder
EXPOSE 8080
ENV HTTP_ADDR=:8080
ENTRYPOINT ["/usr/local/bin/gpu-transcoder"]
