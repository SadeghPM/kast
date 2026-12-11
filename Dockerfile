FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -o /kast .

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=builder /kast /usr/local/bin/kast
WORKDIR /app
EXPOSE 6001 5174 9601
ENTRYPOINT ["/usr/local/bin/kast"]
CMD ["-config", "/app/config/config.yaml", "-dashboard-bind", "0.0.0.0", "-metrics-bind", "0.0.0.0"]
