#!/bin/sh
# 同时拉起桥接(18180)与控制台(18190)；任一进程退出则容器退出交给 restart 策略
trap 'kill 0' TERM INT
/app/miloco-hls-bridge &
P1=$!
/app/miloco-console &
P2=$!
wait $P1 $P2
