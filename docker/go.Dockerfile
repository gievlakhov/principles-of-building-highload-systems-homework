FROM golang:1.27.3-bookworm AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd/leaderboard ./cmd/leaderboard
COPY internal/leaderboard ./internal/leaderboard

RUN CGO_ENABLED=0 go build -trimpath -o /out/leaderboard ./cmd/leaderboard

FROM alpine:3.21.3

COPY --from=build /out/leaderboard /usr/local/bin/leaderboard

ENTRYPOINT ["leaderboard"]
