//! 四合一网关：单一 axum 进程内聚合 id / admin / sharing / drive 四个模块。
//!
//! 设计红线：
//! - 客户端 API 路径完全不变（各模块路由本身已用 /api/id、/api/admin、/api/*、/api/drive 隔离）；
//! - 各模块存储与密钥环保持独立，网关不持有任何业务数据；
//! - 身份只有一套：id 签发 RS256/JWKS，其余三模块验签；网关启动前校验 audience 覆盖；
//! - 四个模块均不注册 /health（由网关统一提供），避免 axum merge 同路径 panic。

use std::env;
use std::error::Error;

mod relay;

use axum::{routing::get, Json, Router};
use serde_json::json;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with(tracing_subscriber::fmt::layer())
        .init();

    let bind = env::var("GATEWAY_BIND").unwrap_or_else(|_| "127.0.0.1:8080".to_owned());

    let id_config = drafftink_id::Config::from_env()?;
    // 启动前校验：id 必须允许另外三个模块的 audience，否则模块验签/卡券会静默失败。
    validate_audiences(&id_config)?;

    tracing::info!("组装身份模块 (id)");
    let id_router = drafftink_id::build_router_for_gateway(&id_config)?;

    tracing::info!("组装行政模块 (admin)");
    let admin_router = admin_api::build_router_for_gateway(&admin_api::Config::from_env()?)?;

    tracing::info!("组装题库模块 (sharing)");
    let sharing_router = item_api::build_router_for_gateway(&item_api::Config::from_env()?).await?;

    tracing::info!("组装网盘模块 (drive)");
    let drive_router =
        netdisk_api::build_router_for_gateway(&netdisk_api::Config::from_env()?).await?;

    let app = Router::new()
        .route("/health", get(health))
        .merge(id_router)
        .merge(admin_router)
        .merge(sharing_router)
        .merge(drive_router);

    // P1 薄事件分发：配置 EVENT_RELAY_HOMEWORK_URL 等三项后启动轮询，否则保持纯聚合。
    if let Some(relay_config) = relay::from_env() {
        tokio::spawn(relay::run(relay_config));
    }

    let listener = tokio::net::TcpListener::bind(&bind).await?;
    tracing::info!(%bind, "drafftink-gateway ready (id + admin + sharing + drive)");
    axum::serve(listener, app).await?;
    Ok(())
}

/// 校验 id 的 allowed_audiences 覆盖三个业务模块。
/// 这是配置漂移高发点：sharing 的 aud 曾未出现在 id 默认值里。
/// 各模块 audience 是固定值或简单环境变量，不构造完整 Config（避免无谓要求 L3 密钥）。
fn validate_audiences(id_config: &drafftink_id::Config) -> Result<(), Box<dyn Error>> {
    let required = [
        ("admin", "admin".to_owned()),
        (
            "sharing",
            env::var("SHARING_AUDIENCE").unwrap_or_else(|_| "sharing".to_owned()),
        ),
        (
            "drive",
            env::var("NETDISK_AUDIENCE").unwrap_or_else(|_| "drive".to_owned()),
        ),
    ];
    for (module, aud) in required {
        if !id_config.allowed_audiences.iter().any(|a| a == &aud) {
            return Err(format!(
                "ID_ALLOWED_AUDIENCES 缺少 {module} 模块的 audience '{aud}'（当前: {:?}）",
                id_config.allowed_audiences
            )
            .into());
        }
    }
    Ok(())
}

async fn health() -> Json<serde_json::Value> {
    Json(json!({
        "status": "ok",
        "service": "drafftink-gateway",
        "modules": ["id", "admin", "sharing", "drive"],
    }))
}
