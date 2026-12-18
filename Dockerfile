# syntax=docker/dockerfile:1

FROM golang:1.27.5 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/keepquick ./cmd/keepquick

FROM alpine:3.22
# wget нужен для healthcheck по /readyz, ca-certificates — для исходящего HTTPS к провайдерам.
RUN apk add --no-cache ca-certificates wget \
    && addgroup -S keepquick && adduser -S keepquick -G keepquick \
    && mkdir -p /app/data/files && chown -R keepquick:keepquick /app
WORKDIR /app
COPY --from=build /out/keepquick /usr/local/bin/keepquick
COPY testdata/ /app/testdata/
USER keepquick
ENTRYPOINT ["keepquick"]