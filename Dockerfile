# miloco 摄像头整套容器：HLS/Ogg 桥接(18180) + Web 控制台(18190)
# 全 Go 实现（桥接 + 控制台），alpine 底座 + 静态 ffmpeg，无 Python/pip 依赖。
# 构建: docker build -t miloco-hls .
# 运行:
#   docker run -d --name miloco-hls --restart unless-stopped \
#     -p 18180:18180 -p 18190:18190 \
#     -v ~/.openclaw/miloco:/config:ro \
#     -v ~/.local/share/miloco-hls:/data \
#     -e MILOCO_CONFIG=/config/config.json \
#     -e BRIDGE_CACHE=/data/cache \
#     -e CONSOLE_SCHEDULES=/data/schedules.json \
#     -e CONSOLE_PASS_FILE=/data/console.pass \
#     miloco-hls
# 说明: miloco 本体仍跑在宿主机(:1810)，容器经 host.docker.internal 访问
# 注意: 必须挂载整个 /config 目录而非单个 config.json——miloco 更新 token 时
# 会替换文件，单文件 bind-mount 会一直指向旧 inode（且内容截断），token 永远读不到
FROM mwader/static-ffmpeg:7.1 AS ff
FROM golang:1.22-alpine AS build
# 国内网络走 goproxy.cn，避免 proxy.golang.org 不可达
ENV GOPROXY=https://goproxy.cn,direct
WORKDIR /src
COPY bridge/ bridge/
COPY console/ console/
RUN cd bridge && go mod tidy && \
    CGO_ENABLED=0 go build -ldflags "-s -w" -o /out/miloco-hls-bridge . && \
    cd ../console && CGO_ENABLED=0 go build -ldflags "-s -w" -o /out/miloco-console .

FROM alpine:3.20

COPY --from=ff /ffmpeg /usr/local/bin/ffmpeg
COPY --from=build /out/miloco-hls-bridge /app/miloco-hls-bridge
COPY --from=build /out/miloco-console /app/miloco-console

WORKDIR /app
COPY start.sh ./
RUN chmod +x start.sh

ENV MILOCO_BASE=http://host.docker.internal:1810 \
    BRIDGE_HOST=0.0.0.0 BRIDGE_PORT=18180 \
    CONSOLE_HOST=0.0.0.0 CONSOLE_PORT=18190

EXPOSE 18180 18190
CMD ["./start.sh"]
