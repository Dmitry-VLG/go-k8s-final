FROM golang:1.26-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /service ./cmd/service
FROM alpine:3.22
RUN adduser -D -u 10001 app
USER app
COPY --from=builder /service /service
EXPOSE 8080
ENTRYPOINT ["/service"]
