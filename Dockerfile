FROM golang:1.27.3-alpine3.24 AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM alpine:3.24.0

RUN apk add --no-cache ca-certificates && addgroup -g 70 app && adduser -D -H -u 1000 -G app app

COPY --from=build /out/ /usr/local/bin/

USER 1000:70

CMD ["producer"]
