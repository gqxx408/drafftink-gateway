# drafftink-gateway · 四合一网关

在**单一 axum 进程**内聚合四个已存在的服务模块：`drafftink-id`（身份）、`drafftink-admin`（行政）、`item-api`（题库 / sharing）、`netdisk-api`（网盘 / drive）。

## 设计边界

- **客户端 API 路径不变**：四个模块的路由本身分别占用 `/api/id/*`、`/api/admin/*`、`/api/*`（题库）、`/api/drive/*`，网关直接 merge，不改任何路径。`/.well-known/jwks.json` 等发现端点也保持在根路径。
- **存储与密钥环仍独立**：id 用 SQLite + RS256 密钥环；admin 用独立 SQLite；题库与网盘用各自的 PostgreSQL（网盘另需 Redis + S3 + L3+ 密钥环）。网关只做进程内组装，不持有业务数据。
- **身份只有一套**：id 签发 token，其余三模块验签。网关启动前会校验 `ID_ALLOWED_AUDIENCES` 覆盖 `admin` / `sharing` / `drive`，避免配置漂移导致静默拒签。
- **统一健康端点**：各模块的 `/health` 在网关模式下不注册，由网关提供 `/health`。admin 的静态目录 fallback 也只在独立部署时挂载，避免吞掉其它模块路由。

## 与独立部署的关系

四个产品**仍可独立部署**：各自的 `main.rs` 保留原有行为（含 `/health` 与静态页）。本仓库是可选的单进程形态，适合中小规模校内部署——省去四个进程、四个端口，消除默认端口全是 `8080` 的冲突。

## 环境变量

沿用四个产品原有的环境变量，另加一个网关自己的：

| 变量 | 说明 | 默认 |
|---|---|---|
| `GATEWAY_BIND` | 网关监听地址 | `127.0.0.1:8080` |
| `ID_*` | id 模块（密钥环路径、audience 列表、DB、seed 用户） | 见 drafftink-id |
| `ADMIN_*` / `ID_KEY_DIR` | admin 模块 | 见 drafftink-admin |
| `SHARING_*` | 题库模块（`SHARING_L3_KEY_B64` 必填） | 见 drafftink-examgen |
| `NETDISK_*` | 网盘模块（PG / Redis / S3 / 双密钥环） | 见 drafftink-netdisk |

**必须显式设置**：`SHARING_L3_KEY_B64`、`NETDISK_*` 的密钥环与 Silo 配置。缺失时模块构造失败，网关 fail-fast 不启动。

## P1 事件分发（薄轮询，无 broker）

不引入 NATS/Kafka：设置以下三项后，网关在自身进程内启动一个定时轮询任务，把 admin 的 outbox 事件投递给订阅方（当前仅 `grade.published` → homework）：

| 变量 | 说明 | 默认 |
|---|---|---|
| `EVENT_RELAY_HOMEWORK_URL` | 中枢地址，如 `http://127.0.0.1:8081`；**未设置则不启动分发** | 无 |
| `EVENT_RELAY_ADMIN_TOKEN` | admin 受众 JWT（需 `AuditRead` 权限与对应 `schoolId` 数据域），用于拉 outbox / 成绩详情 / 确认投递 | 无 |
| `EVENT_RELAY_HOMEWORK_TOKEN` | 中枢 Admin 角色 JWT（`sub` 须为中枢认证源中存在的管理员账号） | 无 |
| `EVENT_RELAY_ADMIN_URL` | admin outbox 地址 | `http://127.0.0.1:8080` |
| `EVENT_RELAY_INTERVAL_SECS` | 轮询间隔 | `5` |
| `EVENT_RELAY_BATCH_LIMIT` | 单轮拉取上限 | `100` |

投递顺序：`GET /api/admin/outbox` → 按 `record_id` 调 `GET /api/admin/grades/:record_id?schoolId=...` 补分数 → `POST {homework}/api/integration/events`（携带原 `event_id`）→ 成功后才 `POST /api/admin/outbox/deliver`。失败不确认，下一轮重投；中枢按 `event_id` 幂等去重，重复投递不产生重复成绩或预警。

### P3 质量分回流（quickmark → examgen）

另设以下四个变量（全部配置齐全才启用该链路）：

| 变量 | 说明 |
|---|---|
| `EVENT_RELAY_QUICKMARK_URL` | quickmark 地址，如 `http://127.0.0.1:8083` |
| `EVENT_RELAY_EXAMGEN_URL` | examgen（sharing）地址 |
| `EVENT_RELAY_QUICKMARK_TOKEN` | `aud=quickmark` 的 id access token，用于拉 quickmark outbox / 题统计 / ack |
| `EVENT_RELAY_EXAMGEN_TOKEN` | `aud=sharing` 的 id access token（需写权限与对应 `schoolId` 数据域），用于调 `POST /api/item-stats/ingest` |

流程：拉 quickmark `GET /api/exchange/outbox` → 过滤 `grade.updated` → 按 `record_id`（交换包 `package_id`）调 quickmark `/item-stats` 取逐题 `stableId`/正确率/区分度 → `POST {examgen}/api/item-stats/ingest`（带原 `event_id`，examgen 按 `(school_id, event_id)` 幂等写 `item_stats`）→ 成功才 `POST quickmark /api/exchange/outbox/ack`。只含无 examgen 引用的本地题时直接确认，不写题库。

## 验证

```bash
cargo clippy --all-targets --release -- -D warnings
cargo test --release
```

## Podman 容器部署

镜像只有一个二进制，但**构建时需要五个 path 依赖仓库的源码**（`Cargo.toml` 用 `../drafftink-*`：contracts 是四个服务的间接依赖，其余四个是直接依赖）。通过 `--build-context` / Compose `additional_contexts` 注入，无需改网关的 Cargo.toml。

### 方式一：Compose（推荐，含 PG / Redis / Silo）

```bash
# 必填：题库 L3 密钥（32 字节 base64）与 Silo 凭据
export SHARING_L3_KEY_B64="$(openssl rand -base64 32)"
export SILO_ACCESS_KEY=minioadmin SILO_SECRET_KEY=change-me-long-password
podman-compose up -d --build      # 或 docker compose up -d --build
curl http://localhost:8080/health
```

`docker-compose.yml` 会自动：起 PG/Redis/Silo → 按序跑题库 schema 迁移 → 构建并启动网关。数据、RS256 密钥环、网盘独立 KEK 都持久化在 `gateway-data` 卷。

### 方式二：纯 podman build

先生成 L3 密钥，然后：

```bash
podman build -t drafftink-gateway:latest \
  -f drafftink-gateway/Containerfile \
  --build-context contractscontext=./drafftink-contracts \
  --build-context idcontext=./drafftink-id \
  --build-context admincontext=./drafftink-admin \
  --build-context sharingcontext=./drafftink-examgen \
  --build-context drivecontext=./drafftink-netdisk \
  ./drafftink-gateway

podman run --rm -p 8080:8080 \
  -v gateway-data:/data \
  -e SHARING_L3_KEY_B64 -e DATABASE_URL -e SILO_ENDPOINT_HOST \
  -e SILO_BUCKET -e SILO_ACCESS_KEY -e SILO_SECRET_KEY \
  drafftink-gateway:latest
```

各外部仓库根目录的 `.containerignore` 会在构建时排除 `target/`、`.git/`，避免把数 GB 产物送进 context。

### 首次启动说明

id 模块首次运行会在 `/data/id` 自动生成 RS256 密钥环（`current.pk8`），随后 admin / 网盘复用同一把密钥验签。**必须持久化 `/data`**：密钥丢失会让所有已签发 token 失效。题库 L3 密钥由运维注入，容器不会自行生成（安全设计）。

从旧的四进程迁移：停止四个服务 → 用同一套环境变量启动容器 → 客户端 API 地址统一指向容器映射端口（路径不变）。回滚只需停容器、按原样重启四个独立服务，数据与密钥环完全共用。
