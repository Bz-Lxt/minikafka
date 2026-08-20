# minikafka

主题、生产消费、消费组位移与 /health。

时钟默认 Asia/Shanghai。数据目录由 `DATA_DIR` 指定，重启后从快照或 WAL 恢复。

```bash
docker compose up -d --wait
curl -sf http://127.0.0.1:18137/health
```

不要把本仓做成桌面工具或业务中台。
