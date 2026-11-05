# 端到端测试部署说明

本目录用裸 K8s manifest（无 helm）把整套服务 + 依赖（MySQL / Redis / Kafka）+ 测试 Job 部署到本地 kind 集群，
再用一个 Go 测试程序（`cmd/e2e-test`）完成「造数 → 下单/撤单 → 校验」，以 Job 退出码判定 PASS/FAIL。

## 目录结构

```
deploy/
├── 00-namespace.yaml        # namespace: atlas
├── 10-mysql.yaml            # MySQL 8.0（PVC + ConfigMap 挂 schema 首次建表）
├── 20-redis.yaml            # Redis 7
├── 30-kafka.yaml            # bitnami/kafka 单节点 KRaft
├── 40-services.yaml         # gateway / order-service / matching-engine
├── 50-test-job.yaml         # e2e-test Job
└── images/                  # 4 个多阶段构建的 Dockerfile
```

## 前置条件

- Docker Desktop（引擎 Running）
- kubectl
- kind

## 一、构建镜像

> 构建上下文是**仓库根目录**（Dockerfile 里会 COPY go.mod/go.sum 和整个源码）。

```bash
cd <仓库根目录>
docker build -f deploy/images/gateway.Dockerfile       -t atlas/gateway:latest       .
docker build -f deploy/images/order-service.Dockerfile -t atlas/order-service:latest .
docker build -f deploy/images/matching-engine.Dockerfile -t atlas/matching-engine:latest .
docker build -f deploy/images/e2e-test.Dockerfile      -t atlas/e2e-test:latest      .
```

## 二、建集群并加载镜像

```bash
kind create cluster --name atlas
kind load docker-image atlas/gateway:latest       --name atlas
kind load docker-image atlas/order-service:latest --name atlas
kind load docker-image atlas/matching-engine:latest --name atlas
kind load docker-image atlas/e2e-test:latest      --name atlas
```

> 改了代码重新构建后，重复 `docker build` + `kind load` 即可；`imagePullPolicy: IfNotPresent` 会优先用本地已加载的镜像。

## 三、部署

```bash
kubectl apply -f deploy/

# 等待依赖与服务就绪（Kafka 首次初始化较慢，给了 5m 超时）
kubectl -n atlas rollout status deploy/mysql redis kafka order-service matching-engine gateway --timeout=5m
```

## 四、跑测试

```bash
kubectl -n atlas apply -f deploy/50-test-job.yaml
kubectl -n atlas logs job/e2e-test -f        # 观察日志，结尾输出 PASS / FAIL

# 通过判定：COMPLETIONS 1/1 且无失败
kubectl -n atlas get job e2e-test

# 重跑：先删掉旧 Job 再 apply
kubectl -n atlas delete -f deploy/50-test-job.yaml
kubectl -n atlas apply -f deploy/50-test-job.yaml
```

## 五、清理

```bash
kind delete cluster --name atlas
```

## 说明 / 已知注意点

- **测试程序直接连 MySQL 校验**（`DATABASE_URL`），写操作全部走网关 HTTP（`GATEWAY_URL`），覆盖完整链路。
- **确定性场景用 BTC-USD（U1/U2），批量场景用 ETH-USD（另一批用户）**，两者走不同交易对/不同 Kafka partition，互不干扰。
- **`KAFKA_RESET_OFFSET=earliest`**：让 consumer 首次加入消费组时从最早 offset 开始读，避免「消息已投递但 consumer 尚未就绪」导致漏读。
- **gateway 的 Redis 连接**：gateway 现在通过 `REDIS_URL` 环境变量读取 Redis 地址（未设置时回退到 `localhost:6379`），在集群里连不上会自动降级为**内存限流 + 内存幂等**，不影响本测试结果。
- **测试只删除自己的数据行**，绝不触碰 `partition_leader_locks`（那是运行中引擎选主用的）。
