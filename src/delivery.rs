use crate::{
    links::{check_limit, graph_tx},
    Cause, Endpoint, Error, Hop, Link, Relation,
};
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use sqlx::{Connection, FromRow, PgConnection, Row};
use uuid::Uuid;

const CONSUMER_MAX: usize = 160;
const ERROR_MAX: usize = 512;
const BACKOFF_CAP_SECS: u64 = 300;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    CauseOpened,
    CauseClosed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, sqlx::FromRow)]
pub struct Subscription {
    pub subscription_id: Uuid,
    pub link_id: Uuid,
    pub subscriber_account_id: Uuid,
    pub consumer: String,
    pub acked_seq: i64,
    pub delivered_seq: i64,
    pub delivery_token: Option<Uuid>,
    pub attempt_count: i32,
    pub next_retry_at: Option<NaiveDateTime>,
    pub last_error: Option<String>,
    pub reconcile_required: bool,
    pub created_at: NaiveDateTime,
    pub updated_at: NaiveDateTime,
    pub revoked_at: Option<NaiveDateTime>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ChangeEvent {
    pub seq: i64,
    pub event_id: Uuid,
    pub event_kind: EventKind,
    pub created_at: NaiveDateTime,
    pub link_id: Uuid,
    pub dependent: Endpoint,
    pub dependent_scope: Option<String>,
    pub dependent_project_id: Option<String>,
    pub basis: Endpoint,
    pub basis_scope: Option<String>,
    pub basis_project_id: Option<String>,
    pub relation: Relation,
    pub change_id: Uuid,
    pub change_kind: String,
    pub change_reason: String,
    pub previous_id: Uuid,
    pub successor_id: Option<Uuid>,
    pub successor_scope: Option<String>,
    pub successor_project_id: Option<String>,
    pub changed_at: NaiveDateTime,
    pub via_link_id: Option<Uuid>,
    pub original_basis: Endpoint,
    pub confirmed_basis: Option<Endpoint>,
    pub confirmed_basis_scope: Option<String>,
    pub confirmed_basis_project_id: Option<String>,
    pub closed_by: Option<Uuid>,
    pub closed_at: Option<NaiveDateTime>,
    pub path: Vec<Hop>,
    pub redelivered: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PullPage {
    pub gap: bool,
    pub reconcile_required: bool,
    pub complete: bool,
    pub watermark_seq: i64,
    pub has_more: bool,
    pub delivery_token: Option<Uuid>,
    pub retry_after_seconds: Option<u64>,
    pub next_after_seq: Option<i64>,
    pub items: Vec<ChangeEvent>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AckResult {
    pub subscription_id: Uuid,
    pub acked_seq: i64,
    pub delivered_seq: i64,
    pub reconcile_required: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RetryAdvice {
    pub subscription_id: Uuid,
    pub attempt_count: i32,
    pub retry_after_seconds: u64,
    pub next_retry_at: NaiveDateTime,
    pub last_error: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ReconcileSnapshot {
    pub subscription_id: Uuid,
    pub watermark_seq: i64,
    pub min_retained_seq: i64,
    pub complete: bool,
    pub link: Link,
}

async fn local_tx<T>(
    conn: &mut PgConnection,
    work: impl AsyncFnOnce(&mut PgConnection) -> Result<T, Error>,
) -> Result<T, Error> {
    let mut tx = conn.begin().await?;
    match work(&mut tx).await {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(error) => {
            tx.rollback().await?;
            Err(error)
        }
    }
}

async fn workspace_watermarks(
    conn: &mut PgConnection,
    ws: Uuid,
) -> Result<(i64, i64, bool), Error> {
    Ok(sqlx::query_as(
        "WITH floor AS (
            SELECT COALESCE(
                (SELECT min_retained_seq FROM knowledge_event_watermarks WHERE workspace_id = $1),
                0
            ) AS min_seq
         )
         SELECT f.min_seq,
                GREATEST(
                    f.min_seq,
                    COALESCE((SELECT MAX(seq) FROM knowledge_change_events WHERE workspace_id = $1), 0)
                ) AS head_seq,
                NOT EXISTS (SELECT FROM knowledge_changes WHERE workspace_id = $1 AND NOT complete)
                AND NOT EXISTS (
                    SELECT FROM workspace_live_knowledge k
                    WHERE k.workspace_id = $1 AND retired_at IS NULL AND superseded_by IS NULL
                      AND valid_until <= now() AT TIME ZONE 'UTC'
                      AND NOT EXISTS (
                          SELECT FROM knowledge_changes c
                          WHERE c.workspace_id = $1
                            AND c.previous_id = k.knowledge_id
                            AND c.kind = 'expired'
                      )
                ) AS complete
         FROM floor f",
    )
    .bind(ws)
    .fetch_one(conn)
    .await?)
}

async fn lock_subscription(
    conn: &mut PgConnection,
    ws: Uuid,
    subscription_id: Uuid,
    subscriber: Uuid,
) -> Result<Subscription, Error> {
    sqlx::query_as(
        "SELECT subscription_id, link_id, subscriber_account_id, consumer,
                acked_seq, delivered_seq, delivery_token, attempt_count,
                next_retry_at, last_error, reconcile_required,
                created_at, updated_at, revoked_at
         FROM knowledge_link_subscriptions
         WHERE workspace_id = $1
           AND subscription_id = $2
           AND subscriber_account_id = $3
           AND revoked_at IS NULL
         FOR UPDATE",
    )
    .bind(ws)
    .bind(subscription_id)
    .bind(subscriber)
    .fetch_optional(conn)
    .await?
    .ok_or(Error::NotFound)
}

pub async fn subscription(
    conn: &mut PgConnection,
    ws: Uuid,
    subscription_id: Uuid,
    subscriber: Uuid,
) -> Result<Subscription, Error> {
    sqlx::query_as(
        "SELECT subscription_id, link_id, subscriber_account_id, consumer,
                acked_seq, delivered_seq, delivery_token, attempt_count,
                next_retry_at, last_error, reconcile_required,
                created_at, updated_at, revoked_at
         FROM knowledge_link_subscriptions
         WHERE workspace_id = $1
           AND subscription_id = $2
           AND subscriber_account_id = $3
           AND revoked_at IS NULL",
    )
    .bind(ws)
    .bind(subscription_id)
    .bind(subscriber)
    .fetch_optional(conn)
    .await?
    .ok_or(Error::NotFound)
}

pub async fn subscribe(
    conn: &mut PgConnection,
    ws: Uuid,
    link_id: Uuid,
    subscriber: Uuid,
    consumer: &str,
    now: NaiveDateTime,
) -> Result<Subscription, Error> {
    let consumer = consumer.trim();
    if consumer.is_empty()
        || consumer.chars().count() > CONSUMER_MAX
        || consumer.chars().any(char::is_control)
    {
        return Err(Error::Invalid("invalid consumer"));
    }
    graph_tx(conn, ws, async |tx| {
        let link_exists: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM knowledge_links WHERE workspace_id = $1 AND link_id = $2 FOR SHARE",
        )
        .bind(ws)
        .bind(link_id)
        .fetch_optional(&mut *tx)
        .await?;
        if link_exists.is_none() {
            return Err(Error::NotFound);
        }

        if let Some(existing) = sqlx::query_as::<_, Subscription>(
            "SELECT subscription_id, link_id, subscriber_account_id, consumer,
                    acked_seq, delivered_seq, delivery_token, attempt_count,
                    next_retry_at, last_error, reconcile_required,
                    created_at, updated_at, revoked_at
             FROM knowledge_link_subscriptions
             WHERE workspace_id = $1
               AND link_id = $2
               AND subscriber_account_id = $3
               AND consumer = $4
               AND revoked_at IS NULL",
        )
        .bind(ws)
        .bind(link_id)
        .bind(subscriber)
        .bind(consumer)
        .fetch_optional(&mut *tx)
        .await?
        {
            return Ok(existing);
        }

        let (has_open_causes, min_retained_seq, head_seq): (bool, i64, i64) = sqlx::query_as(
            "SELECT EXISTS (
                        SELECT 1 FROM knowledge_link_causes
                        WHERE workspace_id = $1 AND link_id = $2 AND closed_at IS NULL
                    ),
                    COALESCE(
                        (SELECT min_retained_seq FROM knowledge_event_watermarks WHERE workspace_id = $1),
                        0
                    ),
                    COALESCE(
                        (SELECT MAX(seq) FROM knowledge_change_events WHERE workspace_id = $1),
                        0
                    )",
        )
        .bind(ws)
        .bind(link_id)
        .fetch_one(&mut *tx)
        .await?;

        let (acked_seq, delivered_seq, reconcile_required) =
            if has_open_causes || min_retained_seq > 0 {
                (0, 0, true)
            } else {
                (head_seq, head_seq, false)
            };

        let subscription_id = Uuid::now_v7();
        Ok(sqlx::query_as(
            "INSERT INTO knowledge_link_subscriptions
                (workspace_id, subscription_id, link_id, subscriber_account_id, consumer,
                 acked_seq, delivered_seq, reconcile_required, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9)
             RETURNING subscription_id, link_id, subscriber_account_id, consumer,
                       acked_seq, delivered_seq, delivery_token, attempt_count,
                       next_retry_at, last_error, reconcile_required,
                       created_at, updated_at, revoked_at",
        )
        .bind(ws)
        .bind(subscription_id)
        .bind(link_id)
        .bind(subscriber)
        .bind(consumer)
        .bind(acked_seq)
        .bind(delivered_seq)
        .bind(reconcile_required)
        .bind(now)
        .fetch_one(&mut *tx)
        .await?)
    })
    .await
}

pub async fn unsubscribe(
    conn: &mut PgConnection,
    ws: Uuid,
    subscription_id: Uuid,
    subscriber: Uuid,
    now: NaiveDateTime,
) -> Result<(), Error> {
    local_tx(conn, async |tx| {
        let updated = sqlx::query(
            "UPDATE knowledge_link_subscriptions
             SET revoked_at = $4, updated_at = $4
             WHERE workspace_id = $1
               AND subscription_id = $2
               AND subscriber_account_id = $3
               AND revoked_at IS NULL",
        )
        .bind(ws)
        .bind(subscription_id)
        .bind(subscriber)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() == 0 {
            return Err(Error::NotFound);
        }
        Ok(())
    })
    .await
}

pub async fn pull_events(
    conn: &mut PgConnection,
    ws: Uuid,
    subscription_id: Uuid,
    subscriber: Uuid,
    after_seq: Option<i64>,
    limit: i64,
    now: NaiveDateTime,
) -> Result<PullPage, Error> {
    check_limit(limit)?;
    if after_seq.is_some_and(|s| s < 0) {
        return Err(Error::Invalid("after_seq must be non-negative"));
    }
    local_tx(conn, async |tx| {
        let sub = lock_subscription(tx, ws, subscription_id, subscriber).await?;
        let (min_retained_seq, head_seq, complete) = workspace_watermarks(tx, ws).await?;
        let effective_after = after_seq.unwrap_or(sub.acked_seq);

        if sub.reconcile_required
            || effective_after < min_retained_seq
            || effective_after > sub.delivered_seq
            || effective_after > head_seq
        {
            if !sub.reconcile_required && (sub.acked_seq < min_retained_seq || after_seq.is_none())
            {
                sqlx::query(
                    "UPDATE knowledge_link_subscriptions
                     SET reconcile_required = true, updated_at = $4
                     WHERE workspace_id = $1 AND subscription_id = $2 AND subscriber_account_id = $3",
                )
                .bind(ws)
                .bind(subscription_id)
                .bind(subscriber)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            }
            return Ok(PullPage {
                gap: true,
                reconcile_required: true,
                complete,
                watermark_seq: head_seq,
                has_more: false,
                delivery_token: None,
                retry_after_seconds: None,
                next_after_seq: None,
                items: Vec::new(),
            });
        }

        if let Some(next_retry_at) = sub.next_retry_at {
            if next_retry_at > now {
                let millis = (next_retry_at - now).num_milliseconds().max(1) as u64;
                let retry_after_seconds = millis.div_ceil(1000);
                return Ok(PullPage {
                    gap: false,
                    reconcile_required: false,
                    complete,
                    watermark_seq: head_seq,
                    has_more: false,
                    delivery_token: None,
                    retry_after_seconds: Some(retry_after_seconds),
                    next_after_seq: None,
                    items: Vec::new(),
                });
            }
        }

        let rows = sqlx::query(
            "WITH RECURSIVE batch AS MATERIALIZED (
                SELECT seq, event_id, change_id, link_id, event_kind, created_at
                FROM knowledge_change_events
                WHERE workspace_id = $1 AND link_id = $2 AND seq > $3
                ORDER BY seq ASC
                LIMIT ($4::bigint + 1)
             ), page AS MATERIALIZED (
                SELECT * FROM batch ORDER BY seq ASC LIMIT $4
             ), meta AS (
                SELECT EXISTS (SELECT FROM batch OFFSET $4) AS has_more
             ), paths AS (
                SELECT p.seq, p.change_id, a.link_id AS hop_id, a.basis AS hop_basis,
                       a.via_link_id, 0 AS depth
                FROM page p
                JOIN knowledge_link_causes a
                  ON a.workspace_id = $1 AND a.change_id = p.change_id AND a.link_id = p.link_id
                UNION ALL
                SELECT p.seq, p.change_id, a.link_id, a.basis, a.via_link_id, p.depth + 1
                FROM paths p
                JOIN knowledge_link_causes a
                  ON a.workspace_id = $1 AND a.change_id = p.change_id AND a.link_id = p.via_link_id
             )
             SELECT m.has_more,
                    p.seq, p.event_id, p.event_kind, p.created_at, p.link_id, p.change_id,
                    l.dependent, l.basis, l.relation,
                    c.kind AS change_kind, c.reason AS change_reason,
                    c.previous_id, c.successor_id, c.changed_at,
                    a.via_link_id, a.basis AS original_basis,
                    CASE WHEN p.event_kind = 'cause_closed' THEN a.confirmed_basis END AS confirmed_basis,
                    cb.scope AS confirmed_basis_scope,
                    cb.project_id AS confirmed_basis_project_id,
                    CASE WHEN p.event_kind = 'cause_closed' THEN a.closed_by END AS closed_by,
                    CASE WHEN p.event_kind = 'cause_closed' THEN a.closed_at END AS closed_at,
                    d.scope AS dependent_scope, d.project_id AS dependent_project_id,
                    b.scope AS basis_scope, b.project_id AS basis_project_id,
                    n.scope AS successor_scope, n.project_id AS successor_project_id,
                    t.hop_id, t.hop_basis, h.scope, h.project_id
             FROM meta m
             LEFT JOIN page p ON true
             LEFT JOIN knowledge_links l
               ON l.workspace_id = $1 AND l.link_id = p.link_id
             LEFT JOIN knowledge_changes c
               ON c.workspace_id = $1 AND c.change_id = p.change_id
             LEFT JOIN knowledge_link_causes a
               ON a.workspace_id = $1 AND a.change_id = p.change_id AND a.link_id = p.link_id
             LEFT JOIN paths t ON t.seq = p.seq
             LEFT JOIN workspace_live_knowledge d ON d.workspace_id = $1 AND d.knowledge_id =
                 CASE WHEN (l.dependent).owner = 'kioku' THEN (l.dependent).version::uuid END
             LEFT JOIN workspace_live_knowledge b ON b.workspace_id = $1 AND b.knowledge_id =
                 CASE WHEN (l.basis).owner = 'kioku' THEN (l.basis).version::uuid END
             LEFT JOIN workspace_live_knowledge n ON n.workspace_id = $1 AND n.knowledge_id = c.successor_id
             LEFT JOIN workspace_live_knowledge cb ON cb.workspace_id = $1 AND cb.knowledge_id =
                 CASE WHEN p.event_kind = 'cause_closed' AND (a.confirmed_basis).owner = 'kioku'
                      THEN (a.confirmed_basis).version::uuid END
             LEFT JOIN workspace_live_knowledge h ON h.workspace_id = $1 AND h.knowledge_id =
                 CASE WHEN (t.hop_basis).owner = 'kioku' THEN (t.hop_basis).version::uuid END
             ORDER BY p.seq ASC, t.depth DESC",
        )
        .bind(ws)
        .bind(sub.link_id)
        .bind(effective_after)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;

        let has_more: bool = rows[0].try_get("has_more")?;
        let mut items: Vec<ChangeEvent> = Vec::new();
        for row in rows {
            let Some(seq) = row.try_get::<Option<i64>, _>("seq")? else {
                break;
            };
            if items.last().is_none_or(|e| e.seq != seq) {
                items.push(ChangeEvent {
                    seq,
                    event_id: row.try_get("event_id")?,
                    event_kind: row.try_get("event_kind")?,
                    created_at: row.try_get("created_at")?,
                    link_id: row.try_get("link_id")?,
                    dependent: row.try_get("dependent")?,
                    dependent_scope: row.try_get("dependent_scope")?,
                    dependent_project_id: row.try_get("dependent_project_id")?,
                    basis: row.try_get("basis")?,
                    basis_scope: row.try_get("basis_scope")?,
                    basis_project_id: row.try_get("basis_project_id")?,
                    relation: row.try_get("relation")?,
                    change_id: row.try_get("change_id")?,
                    change_kind: row.try_get("change_kind")?,
                    change_reason: row.try_get("change_reason")?,
                    previous_id: row.try_get("previous_id")?,
                    successor_id: row.try_get("successor_id")?,
                    successor_scope: row.try_get("successor_scope")?,
                    successor_project_id: row.try_get("successor_project_id")?,
                    changed_at: row.try_get("changed_at")?,
                    via_link_id: row.try_get("via_link_id")?,
                    original_basis: row.try_get("original_basis")?,
                    confirmed_basis: row.try_get("confirmed_basis")?,
                    confirmed_basis_scope: row.try_get("confirmed_basis_scope")?,
                    confirmed_basis_project_id: row.try_get("confirmed_basis_project_id")?,
                    closed_by: row.try_get("closed_by")?,
                    closed_at: row.try_get("closed_at")?,
                    path: Vec::new(),
                    redelivered: seq <= sub.delivered_seq,
                });
            }
            if row.try_get::<Option<Uuid>, _>("hop_id")?.is_some() {
                items.last_mut().unwrap().path.push(Hop::from_row(&row)?);
            }
        }

        let (delivery_token, next_after_seq) = if let Some(last) = items.last() {
            let max_seq = last.seq;
            let token = Uuid::now_v7();
            sqlx::query(
                "UPDATE knowledge_link_subscriptions
                 SET delivered_seq = GREATEST(delivered_seq, $4),
                     delivery_token = $5,
                     updated_at = $6
                 WHERE workspace_id = $1 AND subscription_id = $2 AND subscriber_account_id = $3",
            )
            .bind(ws)
            .bind(subscription_id)
            .bind(subscriber)
            .bind(max_seq)
            .bind(token)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            (Some(token), Some(max_seq))
        } else {
            (None, None)
        };

        Ok(PullPage {
            gap: false,
            reconcile_required: false,
            complete,
            watermark_seq: head_seq,
            has_more,
            delivery_token,
            retry_after_seconds: None,
            next_after_seq,
            items,
        })
    })
    .await
}

pub async fn ack_delivery(
    conn: &mut PgConnection,
    ws: Uuid,
    subscription_id: Uuid,
    subscriber: Uuid,
    up_to_seq: i64,
    reconciled: bool,
    now: NaiveDateTime,
) -> Result<AckResult, Error> {
    if up_to_seq < 0 {
        return Err(Error::Invalid("up_to_seq must be non-negative"));
    }
    local_tx(conn, async |tx| {
        let sub = lock_subscription(tx, ws, subscription_id, subscriber).await?;
        let (min_retained_seq, current_ws_seq, _) = workspace_watermarks(tx, ws).await?;
        if !reconciled && up_to_seq > sub.delivered_seq {
            return Err(Error::Invalid("up_to_seq exceeds delivered sequence"));
        }
        if up_to_seq > sub.delivered_seq.max(current_ws_seq) {
            return Err(Error::Invalid("up_to_seq exceeds latest sequence"));
        }

        let acked_seq = sub.acked_seq.max(up_to_seq);
        let delivered_seq = sub.delivered_seq.max(acked_seq);
        let reconcile_required = if reconciled {
            acked_seq < min_retained_seq
        } else {
            sub.reconcile_required
        };
        let clear_token = acked_seq >= delivered_seq;

        sqlx::query(
            "UPDATE knowledge_link_subscriptions
             SET acked_seq = $4,
                 delivered_seq = $5,
                 attempt_count = 0,
                 next_retry_at = NULL,
                 last_error = NULL,
                 reconcile_required = $6,
                 delivery_token = CASE WHEN $7 THEN NULL ELSE delivery_token END,
                 updated_at = $8
             WHERE workspace_id = $1 AND subscription_id = $2 AND subscriber_account_id = $3",
        )
        .bind(ws)
        .bind(subscription_id)
        .bind(subscriber)
        .bind(acked_seq)
        .bind(delivered_seq)
        .bind(reconcile_required)
        .bind(clear_token)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        Ok(AckResult {
            subscription_id,
            acked_seq,
            delivered_seq,
            reconcile_required,
        })
    })
    .await
}

pub async fn nack_delivery(
    conn: &mut PgConnection,
    ws: Uuid,
    subscription_id: Uuid,
    subscriber: Uuid,
    reason: &str,
    now: NaiveDateTime,
) -> Result<RetryAdvice, Error> {
    let reason = reason.trim();
    if reason.is_empty() || reason.contains('\0') {
        return Err(Error::Invalid("invalid nack reason"));
    }
    let last_error: String = reason.chars().take(ERROR_MAX).collect();

    local_tx(conn, async |tx| {
        let sub = lock_subscription(tx, ws, subscription_id, subscriber).await?;
        let attempt_count = sub.attempt_count.saturating_add(1);
        let shift = attempt_count.clamp(1, 9) as u32;
        let retry_after_seconds = (1u64 << shift).min(BACKOFF_CAP_SECS);
        let next_retry_at = now + chrono::Duration::seconds(retry_after_seconds as i64);

        sqlx::query(
            "UPDATE knowledge_link_subscriptions
             SET attempt_count = $4,
                 next_retry_at = $5,
                 last_error = $6,
                 updated_at = $7
             WHERE workspace_id = $1 AND subscription_id = $2 AND subscriber_account_id = $3",
        )
        .bind(ws)
        .bind(subscription_id)
        .bind(subscriber)
        .bind(attempt_count)
        .bind(next_retry_at)
        .bind(&last_error)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        Ok(RetryAdvice {
            subscription_id,
            attempt_count,
            retry_after_seconds,
            next_retry_at,
            last_error,
        })
    })
    .await
}

async fn read_reconcile_snapshot(
    conn: &mut PgConnection,
    ws: Uuid,
    subscription_id: Uuid,
    subscriber: Uuid,
) -> Result<ReconcileSnapshot, Error> {
    let link_id: Uuid = sqlx::query_scalar(
        "SELECT link_id
         FROM knowledge_link_subscriptions
         WHERE workspace_id = $1
           AND subscription_id = $2
           AND subscriber_account_id = $3
           AND revoked_at IS NULL",
    )
    .bind(ws)
    .bind(subscription_id)
    .bind(subscriber)
    .fetch_optional(&mut *conn)
    .await?
    .ok_or(Error::NotFound)?;

    let rows = sqlx::query(
        "WITH RECURSIVE status AS (
            SELECT COALESCE(
                       (SELECT min_retained_seq FROM knowledge_event_watermarks WHERE workspace_id = $1),
                       0
                   ) AS min_retained_seq,
                   GREATEST(
                       COALESCE((SELECT min_retained_seq FROM knowledge_event_watermarks WHERE workspace_id = $1), 0),
                       COALESCE((SELECT MAX(seq) FROM knowledge_change_events WHERE workspace_id = $1), 0)
                   ) AS watermark_seq,
                   NOT EXISTS (SELECT FROM knowledge_changes WHERE workspace_id = $1 AND NOT complete)
                   AND NOT EXISTS (
                       SELECT FROM workspace_live_knowledge k
                       WHERE k.workspace_id = $1 AND retired_at IS NULL AND superseded_by IS NULL
                         AND valid_until <= now() AT TIME ZONE 'UTC'
                         AND NOT EXISTS (
                             SELECT FROM knowledge_changes c
                             WHERE c.workspace_id = $1
                               AND c.previous_id = k.knowledge_id
                               AND c.kind = 'expired'
                         )
                   ) AS complete
         ), page AS MATERIALIZED (
            SELECT l.*, a.change_id, a.via_link_id, a.basis AS original
            FROM knowledge_links l
            LEFT JOIN knowledge_link_causes a
              ON a.workspace_id = $1 AND a.link_id = l.link_id AND a.closed_at IS NULL
            WHERE l.workspace_id = $1 AND l.link_id = $2
            ORDER BY a.change_id ASC
         ), paths AS (
            SELECT link_id, change_id, link_id AS hop_id, original AS hop_basis, via_link_id, 0 AS depth
            FROM page WHERE change_id IS NOT NULL
            UNION ALL
            SELECT p.link_id, p.change_id, a.link_id, a.basis, a.via_link_id, p.depth + 1
            FROM paths p
            JOIN knowledge_link_causes a
              ON a.workspace_id = $1 AND a.change_id = p.change_id AND a.link_id = p.via_link_id
         )
         SELECT s.min_retained_seq, s.watermark_seq, s.complete,
                p.*, c.kind, c.reason AS change_reason, c.previous_id, c.successor_id,
                d.scope AS dependent_scope, d.project_id AS dependent_project_id,
                b.scope AS basis_scope, b.project_id AS basis_project_id,
                n.scope AS successor_scope, n.project_id AS successor_project_id,
                t.hop_id, t.hop_basis, h.scope, h.project_id,
                CASE WHEN s.complete AND p.change_id IS NULL THEN 'current' ELSE 'review_required' END AS state
         FROM status s
         JOIN page p ON true
         LEFT JOIN knowledge_changes c ON c.workspace_id = $1 AND c.change_id = p.change_id
         LEFT JOIN paths t ON t.link_id = p.link_id AND t.change_id = p.change_id
         LEFT JOIN workspace_live_knowledge d ON d.workspace_id = $1 AND d.knowledge_id =
             CASE WHEN (p.dependent).owner = 'kioku' THEN (p.dependent).version::uuid END
         LEFT JOIN workspace_live_knowledge b ON b.workspace_id = $1 AND b.knowledge_id =
             CASE WHEN (p.basis).owner = 'kioku' THEN (p.basis).version::uuid END
         LEFT JOIN workspace_live_knowledge n ON n.workspace_id = $1 AND n.knowledge_id = c.successor_id
         LEFT JOIN workspace_live_knowledge h ON h.workspace_id = $1 AND h.knowledge_id =
             CASE WHEN (t.hop_basis).owner = 'kioku' THEN (t.hop_basis).version::uuid END
         ORDER BY p.change_id ASC, t.depth DESC",
    )
    .bind(ws)
    .bind(link_id)
    .fetch_all(&mut *conn)
    .await?;

    let first = rows.first().ok_or(Error::NotFound)?;
    let min_retained_seq: i64 = first.try_get("min_retained_seq")?;
    let watermark_seq: i64 = first.try_get("watermark_seq")?;
    let complete: bool = first.try_get("complete")?;
    let mut link = Link::from_row(first)?;

    let mut last_change: Option<Uuid> = None;
    for row in &rows {
        let Some(change_id) = row.try_get::<Option<Uuid>, _>("change_id")? else {
            break;
        };
        if last_change != Some(change_id) {
            link.causes.push(Cause::from_row(row)?);
            last_change = Some(change_id);
        }
        link.causes
            .last_mut()
            .unwrap()
            .path
            .push(Hop::from_row(row)?);
    }

    Ok(ReconcileSnapshot {
        subscription_id,
        watermark_seq,
        min_retained_seq,
        complete,
        link,
    })
}

pub async fn reconcile_snapshot(
    conn: &mut PgConnection,
    ws: Uuid,
    subscription_id: Uuid,
    subscriber: Uuid,
) -> Result<ReconcileSnapshot, Error> {
    if conn.is_in_transaction() {
        let (isolation, read_only): (String, String) = sqlx::query_as(
            "SELECT current_setting('transaction_isolation'),
                    current_setting('transaction_read_only')",
        )
        .fetch_one(&mut *conn)
        .await?;
        if !matches!(isolation.as_str(), "repeatable read" | "serializable") || read_only != "on" {
            return Err(Error::Invalid(
                "reconcile_snapshot requires REPEATABLE READ READ ONLY transaction",
            ));
        }
        read_reconcile_snapshot(conn, ws, subscription_id, subscriber).await
    } else {
        let mut tx = conn
            .begin_with("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .await?;
        match read_reconcile_snapshot(&mut tx, ws, subscription_id, subscriber).await {
            Ok(snapshot) => {
                tx.commit().await?;
                Ok(snapshot)
            }
            Err(error) => {
                tx.rollback().await?;
                Err(error)
            }
        }
    }
}

pub async fn prune_events(
    conn: &mut PgConnection,
    ws: Uuid,
    before_seq: i64,
    now: NaiveDateTime,
) -> Result<u64, Error> {
    if before_seq < 0 {
        return Err(Error::Invalid("before_seq must be non-negative"));
    }
    graph_tx(conn, ws, async |tx| {
        let (_, current_head, _) = workspace_watermarks(tx, ws).await?;
        let deleted =
            sqlx::query("DELETE FROM knowledge_change_events WHERE workspace_id = $1 AND seq < $2")
                .bind(ws)
                .bind(before_seq)
                .execute(&mut *tx)
                .await?
                .rows_affected();

        let effective_floor = before_seq.min(current_head);
        sqlx::query(
            "INSERT INTO knowledge_event_watermarks (workspace_id, min_retained_seq, updated_at)
             VALUES ($1, $2, $3)
             ON CONFLICT (workspace_id) DO UPDATE
                 SET min_retained_seq = GREATEST(
                         knowledge_event_watermarks.min_retained_seq,
                         EXCLUDED.min_retained_seq
                     ),
                     updated_at = EXCLUDED.updated_at",
        )
        .bind(ws)
        .bind(effective_floor)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        Ok(deleted)
    })
    .await
}
