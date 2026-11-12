
# Matching Engine 镜像：多阶段构建。
# 构建命令（在仓库根目录执行）：docker build -f deploy/images/matching-engine.Dockerfile -t atlas/matching-engine:latest .

# ---------- 构建阶段 ----------
FROM golang:1.26.5-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
ENV GOPROXY=https://goproxy.cn,direct
ENV GOSUMDB=off
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/matching-engine

# ---------- 运行阶段 ----------
FROM alpine:3.20
RUN apk add --no-cache ca-certificates && adduser -D -u 10001 app
USER app
COPY --from=builder /out/app /app

EXPOSE 8101
ENTRYPOINT ["/app"]
