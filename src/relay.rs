//! P1 薄事件分发器：定时从 admin 的 outbox 拉新事件，按静态订阅表投递给消费方。
//!
//! 不引入 broker，at-least-once：只有消费方确认成功才调用 `POST /api/admin/outbox/deliver`
//! 标记 `delivered_at`；失败不确认，下一轮重试。消费端按契约 `event_id` 幂等去重，
//! 因此重复投递不会重复计分或重复触发预警。

use std::time::Duration;

use drafftink_contracts::{EventEnvelope, EventKind, EventPayload};
use reqwest::Client;
use serde_json::{json, Value};
use tracing::{info, warn};

/// 默认轮询间隔（秒）。
const DEFAULT_INTERVAL_SECS: u64 = 5;
const DEFAULT_ADMIN_URL: &str = "http://127.0.0.1:8080";
const DEFAULT_BATCH_LIMIT: usize = 100;

/// P3 质量分回流链路：quickmark outbox（grade.updated）→ examgen `item-stats/ingest`。
#[derive(Clone, Debug)]
pub struct QualityRelayConfig {
    pub quickmark_url: String,
    pub examgen_url: String,
    pub quickmark_token: String,
    pub examgen_token: String,
}

#[derive(Clone, Debug)]
pub struct RelayConfig {
    pub admin_url: String,
    pub homework_url: String,
    pub admin_token: String,
    pub homework_token: String,
    pub interval: Duration,
    pub batch_limit: usize,
    pub quality: Option<QualityRelayConfig>,
}

/// P1（grade.published → homework）与 P3（grade.updated → examgen）至少一条配置齐全才启用。
pub fn from_env() -> Option<RelayConfig> {
    let p1 = match (
        env_nonempty("EVENT_RELAY_HOMEWORK_URL"),
        env_nonempty("EVENT_RELAY_ADMIN_TOKEN"),
        env_nonempty("EVENT_RELAY_HOMEWORK_TOKEN"),
    ) {
        (Some(hw), Some(at), Some(ht)) => (hw, at, ht),
        _ => (String::new(), String::new(), String::new()),
    };
    let quality = match (
        env_nonempty("EVENT_RELAY_QUICKMARK_URL"),
        env_nonempty("EVENT_RELAY_EXAMGEN_URL"),
        env_nonempty("EVENT_RELAY_QUICKMARK_TOKEN"),
        env_nonempty("EVENT_RELAY_EXAMGEN_TOKEN"),
    ) {
        (Some(qm), Some(eg), Some(qt), Some(et)) => Some(QualityRelayConfig {
            quickmark_url: qm.trim_end_matches('/').to_owned(),
            examgen_url: eg.trim_end_matches('/').to_owned(),
            quickmark_token: qt,
            examgen_token: et,
        }),
        _ => None,
    };
    if p1.0.is_empty() && quality.is_none() {
        return None;
    }
    let interval_secs = env_nonempty("EVENT_RELAY_INTERVAL_SECS")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(DEFAULT_INTERVAL_SECS);
    let batch_limit = env_nonempty("EVENT_RELAY_BATCH_LIMIT")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(DEFAULT_BATCH_LIMIT);
    Some(RelayConfig {
        admin_url: env_nonempty("EVENT_RELAY_ADMIN_URL")
            .unwrap_or_else(|| DEFAULT_ADMIN_URL.to_string())
            .trim_end_matches('/')
            .to_owned(),
        homework_url: p1.0.trim_end_matches('/').to_owned(),
        admin_token: p1.1,
        homework_token: p1.2,
        interval: Duration::from_secs(interval_secs.max(1)),
        batch_limit: batch_limit.clamp(1, 1000),
        quality,
    })
}

fn env_nonempty(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

/// 订阅表：P1 只接 `grade.published` → homework。
pub fn is_subscribed(kind: EventKind) -> bool {
    matches!(kind, EventKind::GradePublished)
}

/// 常驻轮询循环；单轮异常只告警，不终止网关进程。
pub async fn run(config: RelayConfig) {
    info!(
        admin_url = %config.admin_url,
        homework_url = %config.homework_url,
        interval_secs = config.interval.as_secs(),
        "event relay started"
    );
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_default();
    loop {
        if !config.homework_url.is_empty() {
            match tick(&client, &config).await {
                Ok(delivered) if delivered > 0 => info!(delivered, "event relay tick"),
                Ok(_) => {}
                Err(e) => warn!(error = %e, "event relay tick failed"),
            }
        }
        if config.quality.is_some() {
            match tick_quality(&client, &config).await {
                Ok(delivered) if delivered > 0 => info!(delivered, "quality writeback relay tick"),
                Ok(_) => {}
                Err(e) => warn!(error = %e, "quality writeback relay tick failed"),
            }
        }
        tokio::time::sleep(config.interval).await;
    }
}

/// 单轮拉取与分发，返回本轮成功投递条数。
pub async fn tick(client: &Client, config: &RelayConfig) -> Result<usize, String> {
    if config.homework_url.is_empty() {
        return Ok(0);
    }
    let url = format!("{}/api/admin/outbox", config.admin_url);
    let response = client
        .get(url)
        .bearer_auth(&config.admin_token)
        .query(&[("limit", config.batch_limit)])
        .send()
        .await
        .map_err(|e| format!("pull outbox: {e}"))?;
    if !response.status().is_success() {
        return Err(format!("pull outbox status {}", response.status()));
    }
    let entries: Vec<Value> = response
        .json()
        .await
        .map_err(|e| format!("parse outbox: {e}"))?;

    let mut delivered = 0;
    for entry in entries {
        match deliver_entry(client, config, &entry).await {
            Ok(true) => delivered += 1,
            Ok(false) => {}
            Err(e) => warn!(
                event_id = %entry.get("eventId").and_then(|v| v.as_str()).unwrap_or("?"),
                error = %e,
                "event delivery failed; will retry"
            ),
        }
    }
    Ok(delivered)
}

/// 投递单条 outbox 记录。返回 `Ok(true)` 表示已投递并确认，`Ok(false)` 表示未订阅跳过。
pub async fn deliver_entry(
    client: &Client,
    config: &RelayConfig,
    entry: &Value,
) -> Result<bool, String> {
    let event_id = entry
        .get("eventId")
        .and_then(Value::as_str)
        .ok_or("outbox entry missing eventId")?;
    let payload_json = entry
        .get("payloadJson")
        .and_then(Value::as_str)
        .ok_or("outbox entry missing payloadJson")?;
    let envelope_value: Value =
        serde_json::from_str(payload_json).map_err(|e| format!("parse envelope: {e}"))?;
    let envelope: EventEnvelope = serde_json::from_value(envelope_value.clone())
        .map_err(|e| format!("decode envelope: {e}"))?;
    if !is_subscribed(envelope.kind()) {
        return Ok(false);
    }
    let EventPayload::GradePublished {
        school_id,
        record_id,
        ..
    } = &envelope.payload
    else {
        return Ok(false);
    };

    // 契约正文只带引用，分数/学生从 admin 按 record_id 同步拉取。
    let grade_url = format!("{}/api/admin/grades/{record_id}", config.admin_url);
    let grade_resp = client
        .get(grade_url)
        .bearer_auth(&config.admin_token)
        .query(&[("schoolId", school_id)])
        .send()
        .await
        .map_err(|e| format!("pull grade {record_id}: {e}"))?;
    if !grade_resp.status().is_success() {
        return Err(format!(
            "pull grade {record_id} status {}",
            grade_resp.status()
        ));
    }
    let grade: Value = grade_resp
        .json()
        .await
        .map_err(|e| format!("parse grade {record_id}: {e}"))?;

    let delivery = json!({
        "envelope": envelope_value,
        "gradeDetail": {
            "studentId": grade.get("studentId"),
            "score": grade.get("score"),
            "maxScore": grade.get("maxScore"),
            "assignmentId": record_id,
            "subjectId": grade.get("subjectId"),
        }
    });
    let post_url = format!("{}/api/integration/events", config.homework_url);
    let post_resp = client
        .post(post_url)
        .bearer_auth(&config.homework_token)
        .json(&delivery)
        .send()
        .await
        .map_err(|e| format!("post event {event_id}: {e}"))?;
    if !post_resp.status().is_success() {
        return Err(format!(
            "post event {event_id} status {}",
            post_resp.status()
        ));
    }

    // 消费方已确认（含 duplicate 响应），此时才能标记 outbox 已投递。
    let deliver_url = format!("{}/api/admin/outbox/deliver", config.admin_url);
    let ack = client
        .post(deliver_url)
        .bearer_auth(&config.admin_token)
        .json(&json!({ "eventId": event_id }))
        .send()
        .await
        .map_err(|e| format!("ack outbox {event_id}: {e}"))?;
    if !ack.status().is_success() {
        return Err(format!("ack outbox {event_id} status {}", ack.status()));
    }
    Ok(true)
}

/// P3 质量分回流：从 quickmark outbox 拉 `grade.updated`，按包解析逐题统计后写 examgen。
pub async fn tick_quality(client: &Client, config: &RelayConfig) -> Result<usize, String> {
    let q = config
        .quality
        .as_ref()
        .ok_or_else(|| "quality relay not configured".to_string())?;
    let url = format!("{}/api/exchange/outbox", q.quickmark_url);
    let response = client
        .get(url)
        .bearer_auth(&q.quickmark_token)
        .query(&[("limit", config.batch_limit)])
        .send()
        .await
        .map_err(|e| format!("pull quickmark outbox: {e}"))?;
    if !response.status().is_success() {
        return Err(format!(
            "pull quickmark outbox status {}",
            response.status()
        ));
    }
    // quickmark 响应包在统一 ApiResponse.data 中。
    let body: Value = response
        .json()
        .await
        .map_err(|e| format!("parse quickmark outbox: {e}"))?;
    let entries: Vec<Value> = body
        .get("data")
        .and_then(|d| d.as_array())
        .cloned()
        .unwrap_or_default();

    let mut delivered = 0;
    for entry in entries {
        match deliver_quality_entry(client, q, &entry).await {
            Ok(true) => delivered += 1,
            Ok(false) => {}
            Err(e) => warn!(
                event_id = %entry.get("eventId").and_then(|v| v.as_str()).unwrap_or("?"),
                error = %e,
                "quality writeback failed; will retry"
            ),
        }
    }
    Ok(delivered)
}

/// 单条 `grade.updated` 投递：解析 `record_id`（交换包 package_id）→ 拉题统计 → 写 examgen → 确认。
pub async fn deliver_quality_entry(
    client: &Client,
    q: &QualityRelayConfig,
    entry: &Value,
) -> Result<bool, String> {
    let event_id = entry
        .get("eventId")
        .and_then(|v| v.as_str())
        .ok_or("quickmark outbox entry missing eventId")?;
    let payload_json = entry
        .get("payloadJson")
        .and_then(|v| v.as_str())
        .ok_or("quickmark outbox entry missing payloadJson")?;
    let envelope_value: Value =
        serde_json::from_str(payload_json).map_err(|e| format!("parse envelope: {e}"))?;
    let envelope: EventEnvelope = serde_json::from_value(envelope_value.clone())
        .map_err(|e| format!("decode envelope: {e}"))?;
    if envelope.kind() != EventKind::GradeUpdated {
        return Ok(false);
    }
    let EventPayload::GradeUpdated { record_id, .. } = &envelope.payload else {
        return Ok(false);
    };

    // 契约正文只有 package_id 引用，逐题正确率/区分度从 quickmark 同步拉取。
    let stats_url = format!(
        "{}/api/exchange/packages/{record_id}/item-stats",
        q.quickmark_url
    );
    let stats_resp = client
        .get(stats_url)
        .bearer_auth(&q.quickmark_token)
        .send()
        .await
        .map_err(|e| format!("pull item-stats {record_id}: {e}"))?;
    if !stats_resp.status().is_success() {
        return Err(format!(
            "pull item-stats {record_id} status {}",
            stats_resp.status()
        ));
    }
    let stats_body: Value = stats_resp
        .json()
        .await
        .map_err(|e| format!("parse item-stats {record_id}: {e}"))?;
    let stats: Vec<Value> = stats_body
        .get("data")
        .and_then(|d| d.as_array())
        .cloned()
        .unwrap_or_default();

    // 若本包题目均无 examgen 引用（纯本地题），无需写题库，直接确认避免卡死队列。
    if !stats.is_empty() {
        let ingest_url = format!("{}/api/item-stats/ingest", q.examgen_url);
        let ingest = client
            .post(ingest_url)
            .bearer_auth(&q.examgen_token)
            .json(&json!({ "envelope": envelope_value, "stats": stats }))
            .send()
            .await
            .map_err(|e| format!("post item-stats {event_id}: {e}"))?;
        if !ingest.status().is_success() {
            return Err(format!(
                "post item-stats {event_id} status {}",
                ingest.status()
            ));
        }
    }

    let ack_url = format!("{}/api/exchange/outbox/ack", q.quickmark_url);
    let ack = client
        .post(ack_url)
        .bearer_auth(&q.quickmark_token)
        .json(&json!({ "eventId": event_id }))
        .send()
        .await
        .map_err(|e| format!("ack quickmark {event_id}: {e}"))?;
    if !ack.status().is_success() {
        return Err(format!("ack quickmark {event_id} status {}", ack.status()));
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        extract::State,
        routing::{get, post},
        Json, Router,
    };
    use chrono::Utc;
    use drafftink_contracts::{Actor, ActorRole, Scope, SCHEMA_VERSION};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    fn envelope_json() -> Value {
        let envelope = EventEnvelope {
            event_id: "evt-1".into(),
            schema_version: SCHEMA_VERSION,
            occurred_at: Utc::now(),
            actor: Actor::new("admin-1", ActorRole::SchoolAdmin, Scope::new("sch-1")),
            payload: EventPayload::GradePublished {
                school_id: "sch-1".into(),
                class_id: "class-A".into(),
                subject_id: "Math".into(),
                record_id: "grade-1".into(),
                review_id: "review-1".into(),
            },
            causes: vec![],
        };
        serde_json::to_value(envelope).unwrap()
    }

    fn outbox_entry(payload: Value) -> Value {
        json!({
            "eventId": "evt-1",
            "schoolId": "sch-1",
            "topic": "grade.published",
            "schemaVersion": SCHEMA_VERSION,
            "occurredAt": Utc::now().to_rfc3339(),
            "actorId": "admin-1",
            "payloadJson": payload.to_string(),
            "deliveredAt": null
        })
    }

    #[derive(Default)]
    struct MockState {
        ack_count: AtomicUsize,
        fail_consumer: bool,
        seen_delivery: std::sync::Mutex<Option<Value>>,
        seen_event_ids: std::sync::Mutex<Vec<String>>,
    }

    fn mock_server(state: Arc<MockState>) -> Router {
        Router::new()
            .route(
                "/api/admin/outbox",
                get(|| async { Json(vec![outbox_entry(envelope_json())]) }),
            )
            .route(
                "/api/admin/grades/{record_id}",
                get(|| async {
                    Json(json!({
                        "recordId": "grade-1",
                        "schoolId": "sch-1",
                        "classId": "class-A",
                        "subjectId": "Math",
                        "studentId": "stu-1",
                        "score": 88,
                        "maxScore": 100
                    }))
                }),
            )
            .route(
                "/api/admin/outbox/deliver",
                post(move |State(st): State<Arc<MockState>>| async move {
                    st.ack_count.fetch_add(1, Ordering::SeqCst);
                    Json(json!({ "status": "ok" }))
                }),
            )
            .route(
                "/api/integration/events",
                post(
                    move |State(st): State<Arc<MockState>>, Json(body): Json<Value>| async move {
                        if let Some(id) = body["envelope"]["eventId"].as_str() {
                            st.seen_event_ids.lock().unwrap().push(id.to_string());
                        }
                        *st.seen_delivery.lock().unwrap() = Some(body);
                        if st.fail_consumer {
                            (
                                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                                Json(json!({})),
                            )
                        } else {
                            (axum::http::StatusCode::OK, Json(json!({ "status": "ok" })))
                        }
                    },
                ),
            )
            .with_state(state)
    }

    async fn spawn(config: RelayConfig, fail_consumer: bool) -> (String, Arc<MockState>) {
        let state = Arc::new(MockState {
            fail_consumer,
            ..Default::default()
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = mock_server(state.clone());
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let url = format!("http://{addr}");
        let cfg = RelayConfig {
            admin_url: url.clone(),
            homework_url: url,
            ..config
        };
        (cfg.admin_url.clone(), state)
    }

    fn base_config() -> RelayConfig {
        RelayConfig {
            admin_url: String::new(),
            homework_url: String::new(),
            admin_token: "admin-jwt".into(),
            homework_token: "homework-jwt".into(),
            interval: Duration::from_secs(1),
            batch_limit: 100,
            quality: None,
        }
    }

    #[tokio::test]
    async fn tick_delivers_grade_and_acks_outbox() {
        let (url, state) = spawn(base_config(), false).await;
        let cfg = RelayConfig {
            admin_url: url.clone(),
            homework_url: url,
            ..base_config()
        };
        let client = Client::new();
        assert_eq!(tick(&client, &cfg).await.unwrap(), 1);
        assert_eq!(state.ack_count.load(Ordering::SeqCst), 1);
        let delivery = state.seen_delivery.lock().unwrap().clone().unwrap();
        assert_eq!(delivery["envelope"]["eventId"], "evt-1");
        assert_eq!(delivery["gradeDetail"]["studentId"], "stu-1");
        assert_eq!(delivery["gradeDetail"]["score"], 88);
        assert_eq!(delivery["gradeDetail"]["assignmentId"], "grade-1");
    }

    #[tokio::test]
    async fn consumer_failure_does_not_ack_outbox() {
        let (url, state) = spawn(base_config(), true).await;
        let cfg = RelayConfig {
            admin_url: url.clone(),
            homework_url: url,
            ..base_config()
        };
        let client = Client::new();
        assert_eq!(tick(&client, &cfg).await.unwrap(), 0);
        assert_eq!(state.ack_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn replay_keeps_same_event_id_for_consumer_dedupe() {
        let (url, state) = spawn(base_config(), false).await;
        let cfg = RelayConfig {
            admin_url: url.clone(),
            homework_url: url,
            ..base_config()
        };
        let client = Client::new();
        assert_eq!(tick(&client, &cfg).await.unwrap(), 1);
        assert_eq!(tick(&client, &cfg).await.unwrap(), 1);
        assert_eq!(state.ack_count.load(Ordering::SeqCst), 2);
        assert_eq!(
            *state.seen_event_ids.lock().unwrap(),
            vec!["evt-1".to_string(), "evt-1".to_string()]
        );
    }

    #[test]
    fn subscription_only_covers_grade_published() {
        assert!(is_subscribed(EventKind::GradePublished));
        assert!(!is_subscribed(EventKind::GradeUpdated));
    }

    #[derive(Default)]
    struct QualityMockState {
        ingest_count: AtomicUsize,
        ack_count: AtomicUsize,
        fail_ingest: bool,
        last_ingest: std::sync::Mutex<Option<Value>>,
    }

    async fn spawn_quality_mock(fail_ingest: bool) -> (QualityRelayConfig, Arc<QualityMockState>) {
        let env = EventEnvelope {
            event_id: "evt-gu-pkg-1".into(),
            schema_version: SCHEMA_VERSION,
            occurred_at: Utc::now(),
            actor: Actor::new("quickmark", ActorRole::Teacher, Scope::new("sch-1")),
            payload: EventPayload::GradeUpdated {
                school_id: "sch-1".into(),
                class_id: "class-A".into(),
                subject_id: "Math".into(),
                record_id: "pkg-1".into(),
            },
            causes: vec![],
        };
        let entry = json!({
            "eventId": env.event_id,
            "schoolId": "sch-1",
            "topic": "grade.updated",
            "payloadJson": serde_json::to_string(&env).unwrap(),
        });
        let state = Arc::new(QualityMockState {
            fail_ingest,
            ..Default::default()
        });
        let app = Router::new()
            .route(
                "/api/exchange/outbox",
                get(move || {
                    let e = entry.clone();
                    async move { Json(json!({ "code": 0, "data": [e], "message": "" })) }
                }),
            )
            .route(
                "/api/exchange/packages/{pkg}/item-stats",
                get(|| async {
                    Json(json!({
                        "code": 0,
                        "message": "",
                        "data": [{
                            "stableId": "examgen-item-1",
                            "correctRate": 0.75,
                            "discrimination": 0.6,
                            "usedCount": 4,
                            "minutes": 5
                        }]
                    }))
                }),
            )
            .route(
                "/api/exchange/outbox/ack",
                post(|State(st): State<Arc<QualityMockState>>| async move {
                    st.ack_count.fetch_add(1, Ordering::SeqCst);
                    Json(json!({ "code": 0, "data": {}, "message": "" }))
                }),
            )
            .route(
                "/api/item-stats/ingest",
                post(
                    |State(st): State<Arc<QualityMockState>>, Json(body): Json<Value>| async move {
                        *st.last_ingest.lock().unwrap() = Some(body);
                        if st.fail_ingest {
                            axum::http::StatusCode::INTERNAL_SERVER_ERROR
                        } else {
                            st.ingest_count.fetch_add(1, Ordering::SeqCst);
                            axum::http::StatusCode::OK
                        }
                    },
                ),
            )
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let url = format!("http://{addr}");
        (
            QualityRelayConfig {
                quickmark_url: url.clone(),
                examgen_url: url,
                quickmark_token: "qm-token".into(),
                examgen_token: "eg-token".into(),
            },
            state,
        )
    }

    #[tokio::test]
    async fn quality_writeback_delivers_grade_updated_to_examgen_and_acks() {
        let (q, state) = spawn_quality_mock(false).await;
        let mut cfg = base_config();
        cfg.quality = Some(q);
        let client = Client::new();
        assert_eq!(tick_quality(&client, &cfg).await.unwrap(), 1);
        assert_eq!(state.ingest_count.load(Ordering::SeqCst), 1);
        assert_eq!(state.ack_count.load(Ordering::SeqCst), 1);
        let body = state.last_ingest.lock().unwrap().clone().unwrap();
        assert_eq!(body["envelope"]["eventId"], "evt-gu-pkg-1");
        assert_eq!(body["stats"][0]["stableId"], "examgen-item-1");
        assert!((body["stats"][0]["correctRate"].as_f64().unwrap() - 0.75).abs() < 1e-9);
    }

    #[tokio::test]
    async fn quality_writeback_failure_does_not_ack_quickmark() {
        let (q, state) = spawn_quality_mock(true).await;
        let mut cfg = base_config();
        cfg.quality = Some(q);
        let client = Client::new();
        assert_eq!(tick_quality(&client, &cfg).await.unwrap(), 0);
        assert_eq!(state.ack_count.load(Ordering::SeqCst), 0);
    }
}
