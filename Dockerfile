# syntax=docker/dockerfile:1
FROM golang:1.24-alpine AS builder
WORKDIR /src
ENV GOPROXY=https://proxy.golang.org,direct
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/fstream-broker ./cmd/fstream-broker

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /out/fstream-broker /usr/local/bin/fstream-broker
EXPOSE 9200 9092
ENTRYPOINT ["/usr/local/bin/fstream-broker"]
CMD ["--listen=:9200", "--kafka-listen=:9092", "--retention-sweep=30s"]
