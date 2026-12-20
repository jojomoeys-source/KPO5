FROM golang:1.24-alpine AS build
RUN apk add --no-cache build-base
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=1 go build -trimpath \
    -ldflags '-linkmode external -extldflags -static' \
    -o /vyshmarket ./cmd/vyshmarket

FROM alpine:3.22
WORKDIR /app
COPY --from=build /vyshmarket /usr/local/bin/vyshmarket
ENTRYPOINT ["vyshmarket"]
