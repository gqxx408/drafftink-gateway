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

## 验证

```bash
cargo clippy --all-targets --release -- -D warnings
cargo test --release
```

从旧的四进程迁移：停止四个服务 → 用同一套环境变量启动网关 → 客户端 API 地址统一指向 `GATEWAY_BIND`（路径不变）。回滚只需停网关、按原样重启四个独立服务，数据与密钥环完全共用。
