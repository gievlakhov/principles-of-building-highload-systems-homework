FROM golang:1.27.3-alpine3.24 AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal
COPY pkg ./pkg

RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM alpine:3.22.2

RUN apk add --no-cache ca-certificates && addgroup -g 472 app && adduser -D -H -u 472 -G app app

COPY --from=build /out/ /usr/local/bin/

USER 472:472

CMD ["app"]
