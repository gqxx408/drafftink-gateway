# 四合一网关容器（podman / docker 兼容）。
#
# 构建上下文是 gateway 仓库本身，五个 path 依赖仓库通过 additional_contexts 注入：
#   drafftink-contracts（间接依赖）/ drafftink-id / drafftink-admin /
#   drafftink-examgen / drafftink-netdisk
# 用 podman-compose（或 docker compose）时见 docker-compose.yml；
# 纯 podman build 示例见 README。
#
# 多阶段：builder 在 /src 下按工作区相对布局摆好 5 个仓库并 release 编译，
# runtime 只带一个静态可运行的二进制与非 root 用户。

ARG RUST_IMAGE=rust:1.99-slim-bookworm
ARG RUNTIME_IMAGE=debian:bookworm-slim

FROM ${RUST_IMAGE} AS builder
ENV CARGO_NET_RETRY=10 \
    CARGO_HTTP_MULTIPLEXING=false \
    CARGO_TERM_COLOR=never
WORKDIR /src

# 四个外部依赖仓库由 additional_contexts 提供，放到与 gateway 同级的位置，
# 使 Cargo.toml 里的 path = "../drafftink-*" 原样成立。
COPY --from=idcontext . /src/drafftink-id
COPY --from=admincontext . /src/drafftink-admin
COPY --from=sharingcontext . /src/drafftink-examgen
COPY --from=drivecontext . /src/drafftink-netdisk
# contracts 是四个服务的间接依赖（各自 Cargo.toml 用 ../drafftink-contracts）。
COPY --from=contractscontext . /src/drafftink-contracts
COPY . /src/drafftink-gateway

# --locked：Cargo.lock 随仓库提交，保证可复现构建。
RUN cargo build --release --locked --manifest-path /src/drafftink-gateway/Cargo.toml -p drafftink-gateway

FROM ${RUNTIME_IMAGE} AS runtime
# CA 证书来自基础镜像，供题库模块通过 HTTPS 拉取 id 的 JWKS。
RUN groupadd --system gateway \
    && useradd --system --gid gateway gateway \
    && mkdir -p /data/id /data/admin /data/netdisk /data/drive-keys \
    && chown -R gateway:gateway /data

COPY --from=builder /src/drafftink-gateway/target/release/drafftink-gateway /usr/local/bin/drafftink-gateway

USER gateway
WORKDIR /data

# 容器内必须监听 0.0.0.0 才能被外部访问；宿主端口映射由 compose 的 ports 控制。
ENV GATEWAY_BIND=0.0.0.0:8080 \
    ID_KEY_DIR=/data/id \
    ID_DB_PATH=/data/id/identity.sqlite3 \
    ADMIN_DB_PATH=/data/admin/admin.sqlite3 \
    NETDISK_KEY_DIR=/data/drive-keys \
    CAPABILITY_DB=/data/netdisk/capabilities.sqlite3
EXPOSE 8080

ENTRYPOINT ["drafftink-gateway"]
