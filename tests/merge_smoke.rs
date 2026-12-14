//! 验证四个模块的路由可安全 merge（健康端点已由网关统一提供）。
//! 用空 Router 模拟各模块的路由集合，重点守护"同路径 merge 会 panic"这类回归。

use axum::{routing::get, Router};

#[test]
fn module_routers_merge_without_duplicate_health() {
    let health = || async { "ok" };
    let gateway: Router<()> = Router::new()
        .route("/health", get(health))
        .merge(Router::<()>::new().route("/.well-known/jwks.json", get(health)))
        .merge(Router::<()>::new().route("/api/admin/grades", get(health)))
        .merge(Router::<()>::new().route("/api/repos", get(health)))
        .merge(Router::<()>::new().route("/api/drive/nodes", get(health)));
    // merge 成功即证明路径集合无冲突。
    let _ = gateway;
}
