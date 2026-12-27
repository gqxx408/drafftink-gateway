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

#[derive(Clone, Debug)]
pub struct RelayConfig {
    pub admin_url: String,
    pub homework_url: String,
    pub admin_token: String,
    pub homework_token: String,
    pub interval: Duration,
    pub batch_limit: usize,
}

/// 未配置 `EVENT_RELAY_HOMEWORK_URL` 时返回 `None`（网关保持纯聚合行为）。
pub fn from_env() -> Option<RelayConfig> {
    let homework_url = env_nonempty("EVENT_RELAY_HOMEWORK_URL")?;
    let admin_token = env_nonempty("EVENT_RELAY_ADMIN_TOKEN")?;
    let homework_token = env_nonempty("EVENT_RELAY_HOMEWORK_TOKEN")?;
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
        homework_url: homework_url.trim_end_matches('/').to_owned(),
        admin_token,
        homework_token,
        interval: Duration::from_secs(interval_secs.max(1)),
        batch_limit: batch_limit.clamp(1, 1000),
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
        match tick(&client, &config).await {
            Ok(delivered) if delivered > 0 => info!(delivered, "event relay tick"),
            Ok(_) => {}
            Err(e) => warn!(error = %e, "event relay tick failed"),
        }
        tokio::time::sleep(config.interval).await;
    }
}

/// 单轮拉取与分发，返回本轮成功投递条数。
pub async fn tick(client: &Client, config: &RelayConfig) -> Result<usize, String> {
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
}
