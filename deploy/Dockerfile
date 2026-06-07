# Build the fs-agent binary in a small static image. Multi-stage so the
# final container only carries the binary + a tiny base.
FROM golang:1.22-alpine AS build

WORKDIR /src

# Cache module downloads
COPY go.mod go.sum* ./
RUN go mod download

COPY . .

# Static build so we can run on alpine (or scratch) without libc gymnastics.
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags='-s -w' -o /out/fs-agent ./cmd/fs-agent

FROM alpine:3.19
RUN apk add --no-cache ca-certificates tini
COPY --from=build /out/fs-agent /usr/local/bin/fs-agent
RUN mkdir -p /var/lib/fs-agent /data
ENTRYPOINT ["/sbin/tini", "--", "/usr/local/bin/fs-agent"]
