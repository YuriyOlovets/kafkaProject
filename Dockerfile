FROM golang:1.22-alpine AS builder

WORKDIR /src
RUN apk add --no-cache git
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG APP_CMD=./cmd/messenger
RUN CGO_ENABLED=0 GOOS=linux go build -o /app ${APP_CMD}

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
WORKDIR /app
COPY --from=builder /app /app/app
ENTRYPOINT ["/app/app"]
