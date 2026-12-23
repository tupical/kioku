use crate::{Error, State, VALID};
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use sqlx::{Connection, PgConnection};
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "knowledge_endpoint")]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    pub owner: String,
    pub kind: String,
    pub id: String,
    pub version: String,
}

impl Endpoint {
    pub fn knowledge(series: Uuid, version: Uuid) -> Self {
        Self {
            owner: "kioku".into(),
            kind: "knowledge".into(),
            id: series.to_string(),
            version: version.to_string(),
        }
    }

    fn validate(&self) -> Result<(), Error> {
        let parts = [&self.owner, &self.kind, &self.id, &self.version];
        // Two endpoints share a PostgreSQL btree key.
        if parts
            .iter()
            .any(|s| s.trim().is_empty() || s.contains('\0'))
            || parts.iter().map(|s| s.len()).sum::<usize>() > 1024
        {
            return Err(Error::Invalid("invalid endpoint"));
        }
        if self.owner == "kioku" {
            let parse = |s: &str| {
                s.parse()
                    .map_err(|_| Error::Invalid("expected knowledge UUID"))
            };
            if *self != Self::knowledge(parse(&self.id)?, parse(&self.version)?) {
                return Err(Error::Invalid("expected canonical knowledge endpoint"));
            }
        }
        Ok(())
    }

    async fn lock(&self, conn: &mut PgConnection, ws: Uuid) -> Result<(), Error> {
        if self.owner == "kioku" {
            let valid: bool = sqlx::query_scalar(&format!(
                "SELECT retired_at IS NULL AND superseded_by IS NULL AND {VALID}
                 FROM workspace_live_knowledge
                 WHERE workspace_id=$1 AND series_id=$2::text::uuid AND knowledge_id=$3::text::uuid
                 FOR SHARE"
            ))
            .bind(ws)
            .bind(&self.id)
            .bind(&self.version)
            .fetch_optional(conn)
            .await?
            .ok_or(Error::NotFound)?;
            if !valid {
                return Err(Error::Conflict(State::Inactive));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "lowercase")]
#[serde(rename_all = "lowercase")]
pub enum Relation {
    Basis,
    Mention,
}

async fn emit_change_events(
    conn: &mut PgConnection,
    ws: Uuid,
    event_kind: &str,
    pairs: &[(Uuid, Uuid)],
) -> Result<(), Error> {
    if pairs.is_empty() {
        return Ok(());
    }
    let mut event_ids = Vec::with_capacity(pairs.len());
    let mut change_ids = Vec::with_capacity(pairs.len());
    let mut link_ids = Vec::with_capacity(pairs.len());
    for &(change_id, link_id) in pairs {
        event_ids.push(Uuid::now_v7());
        change_ids.push(change_id);
        link_ids.push(link_id);
    }
    sqlx::query(
        "INSERT INTO knowledge_change_events
            (workspace_id, event_id, change_id, link_id, event_kind)
         SELECT $1, u.event_id, u.change_id, u.link_id, $5
         FROM UNNEST($2::uuid[], $3::uuid[], $4::uuid[])
             WITH ORDINALITY AS u(event_id, change_id, link_id, ord)
         ORDER BY u.ord",
    )
    .bind(ws)
    .bind(&event_ids)
    .bind(&change_ids)
    .bind(&link_ids)
    .bind(event_kind)
    .execute(conn)
    .await?;
    Ok(())
}

// Acquire before row locks. SQLx queues rollback on drop, which can stall the next writer
// until the failed connection is used again, so await rollback on every error.
pub(crate) async fn graph_tx<T>(
    conn: &mut PgConnection,
    ws: Uuid,
    write: impl AsyncFnOnce(&mut PgConnection) -> Result<T, Error>,
) -> Result<T, Error> {
    let mut tx = conn.begin().await?;
    let result = async {
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended('kioku:' || $1::uuid::text, 0))",
        )
        .bind(ws)
        .execute(&mut *tx)
        .await?;
        write(&mut tx).await
    }
    .await;
    match result {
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

pub async fn link(
    conn: &mut PgConnection,
    workspace: Uuid,
    dependent: &Endpoint,
    basis: &Endpoint,
    relation: Relation,
    reason: &str,
    actor: Uuid,
) -> Result<Uuid, Error> {
    dependent.validate()?;
    basis.validate()?;
    let reason = reason.trim();
    if reason.is_empty() || reason.contains('\0') || reason.chars().count() > 600 {
        return Err(Error::Invalid("invalid link reason"));
    }
    graph_tx(conn, workspace, async |tx| {
        // A retry after the original basis changed must still find its open causes.
        if let Some((id, same_version)) = sqlx::query_as::<_, (Uuid, bool)>(
            "SELECT link_id, basis=$3 FROM knowledge_links
             WHERE workspace_id=$1 AND dependent=$2 AND relation=$4
               AND (basis).owner=($3::knowledge_endpoint).owner
               AND (basis).kind=($3::knowledge_endpoint).kind
               AND (basis).id=($3::knowledge_endpoint).id",
        )
        .bind(workspace)
        .bind(dependent)
        .bind(basis)
        .bind(relation)
        .fetch_optional(&mut *tx)
        .await?
        {
            if !same_version {
                return Err(Error::Conflict(State::ConfirmExistingLink(id)));
            }
            return Ok(id);
        }
        dependent.lock(tx, workspace).await?;
        basis.lock(tx, workspace).await?;
        let id = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO knowledge_links
                (workspace_id,link_id,dependent,basis,relation,reason,created_by,created_at,checked_by,checked_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7,now() AT TIME ZONE 'UTC',$7,now() AT TIME ZONE 'UTC')",
        ).bind(workspace).bind(id).bind(dependent).bind(basis).bind(relation)
            .bind(reason).bind(actor).execute(&mut *tx).await?;
        inherit_causes(tx, workspace, id).await?;
        Ok(id)
    }).await
}

pub async fn confirm_link(
    conn: &mut PgConnection,
    workspace: Uuid,
    link_id: Uuid,
    basis: &Endpoint,
    changes: &[Uuid],
    actor: Uuid,
) -> Result<(), Error> {
    basis.validate()?;
    if changes.is_empty() || changes.len() > 100 {
        return Err(Error::Invalid("expected 1..100 changes"));
    }
    graph_tx(conn, workspace, async |tx| {
        basis.lock(tx, workspace).await?;
        let old: Endpoint = sqlx::query_scalar(
            "SELECT basis FROM knowledge_links WHERE workspace_id=$1 AND link_id=$2 FOR UPDATE",
        )
        .bind(workspace)
        .bind(link_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::NotFound)?;
        if old.owner != basis.owner || old.kind != basis.kind || old.id != basis.id {
            return Err(Error::Invalid("different basis"));
        }
        let mut closed: Vec<Uuid> = sqlx::query_scalar(
            "UPDATE knowledge_link_causes SET closed_by=$4, closed_at=now() AT TIME ZONE 'UTC',
                    confirmed_basis=$5
             WHERE workspace_id=$1 AND link_id=$2 AND change_id=ANY($3) AND closed_at IS NULL
             RETURNING change_id",
        )
        .bind(workspace)
        .bind(link_id)
        .bind(changes)
        .bind(actor)
        .bind(basis)
        .fetch_all(&mut *tx)
        .await?;
        if closed.len() != changes.len() {
            return Err(Error::Invalid(
                "expected distinct open changes on this link",
            ));
        }
        closed.sort();
        let pairs: Vec<(Uuid, Uuid)> = closed.into_iter().map(|c| (c, link_id)).collect();
        emit_change_events(tx, workspace, "cause_closed", &pairs).await?;
        sqlx::query(
            "UPDATE knowledge_links SET basis=$3, checked_by=$4, checked_at=now() AT TIME ZONE 'UTC'
             WHERE workspace_id=$1 AND link_id=$2",
        )
        .bind(workspace)
        .bind(link_id)
        .bind(basis)
        .bind(actor)
        .execute(&mut *tx)
        .await?;
        if old != *basis {
            inherit_causes(tx, workspace, link_id).await?;
        }
        Ok(())
    })
    .await
}

async fn inherit_causes(conn: &mut PgConnection, ws: Uuid, link: Uuid) -> Result<(), Error> {
    // Only a new (change, link) may restart a walk. Closed causes and their paths stay intact.
    let changes: Vec<Uuid> = sqlx::query_scalar(
        "WITH target AS (
            SELECT dependent,basis,relation FROM knowledge_links WHERE workspace_id=$1 AND link_id=$2
         ), inherited AS (
            INSERT INTO knowledge_link_causes (workspace_id,change_id,link_id,via_link_id,basis)
            SELECT DISTINCT ON (a.change_id) $1,a.change_id,$2,p.link_id,t.basis
            FROM target t JOIN knowledge_links p ON p.workspace_id=$1 AND p.dependent=t.basis
            JOIN knowledge_link_causes a ON a.workspace_id=$1 AND a.link_id=p.link_id
            WHERE p.relation='basis' AND a.closed_at IS NULL
            ORDER BY a.change_id,p.link_id
            ON CONFLICT DO NOTHING RETURNING change_id
         ), queued AS (
            INSERT INTO knowledge_walk (workspace_id,change_id,node,via_link_id)
            SELECT $1,i.change_id,t.dependent,$2 FROM inherited i CROSS JOIN target t
            WHERE t.relation='basis' AND EXISTS (
                SELECT FROM knowledge_links l WHERE l.workspace_id=$1 AND l.basis=t.dependent)
            ON CONFLICT (workspace_id,change_id,node) DO UPDATE
                SET via_link_id=EXCLUDED.via_link_id, after_link=NULL, done=false
            RETURNING change_id
         ), reopened AS (
            UPDATE knowledge_changes SET complete=false
            WHERE workspace_id=$1 AND change_id IN (SELECT change_id FROM queued)
         )
         SELECT change_id FROM inherited ORDER BY change_id",
    )
    .bind(ws)
    .bind(link)
    .fetch_all(&mut *conn)
    .await?;
    let pairs: Vec<(Uuid, Uuid)> = changes.into_iter().map(|c| (c, link)).collect();
    emit_change_events(conn, ws, "cause_opened", &pairs).await?;
    Ok(())
}

#[derive(sqlx::FromRow)]
struct Cursor {
    node: Endpoint,
    via_link_id: Uuid,
    after_link: Option<Uuid>,
}

// The first page (the changed revision itself) is deliberately unbounded.
async fn mark(
    conn: &mut PgConnection,
    ws: Uuid,
    change: Uuid,
    root: &Endpoint,
    cursor: Option<&Cursor>,
    limit: Option<i64>,
) -> Result<(i64, Option<Uuid>, bool), Error> {
    let node = cursor.map_or(root, |c| &c.node);
    let via = cursor.map(|c| c.via_link_id);
    let after = cursor.and_then(|c| c.after_link).unwrap_or_default();
    let (count, cursor, more, marked): (i64, Option<Uuid>, bool, Vec<Uuid>) = sqlx::query_as(
        "WITH batch AS MATERIALIZED (
            SELECT link_id, dependent, relation FROM knowledge_links
            WHERE workspace_id=$1 AND basis=$3 AND link_id > $5
            ORDER BY link_id LIMIT ($6::bigint + 1)
         ), page AS MATERIALIZED (
            SELECT * FROM batch ORDER BY link_id LIMIT $6
         ), marked AS (
            INSERT INTO knowledge_link_causes (workspace_id,change_id,link_id,via_link_id,basis)
            SELECT $1,$2,link_id,$4,$3 FROM page ON CONFLICT DO NOTHING RETURNING link_id
         ), queued AS (
            INSERT INTO knowledge_walk (workspace_id,change_id,node,via_link_id)
            SELECT $1,$2,p.dependent,p.link_id FROM page p JOIN marked USING (link_id)
            WHERE p.relation='basis' AND p.dependent <> $7 AND EXISTS (
                SELECT FROM knowledge_links l WHERE l.workspace_id=$1 AND l.basis=p.dependent)
            ORDER BY p.link_id
            ON CONFLICT (workspace_id,change_id,node) DO UPDATE
                SET via_link_id=EXCLUDED.via_link_id, after_link=NULL, done=false
            -- Dependents added after the previous path was confirmed may have no cause.
            WHERE EXISTS (SELECT FROM knowledge_link_causes a
                WHERE a.workspace_id=$1 AND a.change_id=$2
                  AND a.link_id=knowledge_walk.via_link_id AND a.closed_at IS NOT NULL)
         )
         SELECT count(*), (SELECT link_id FROM page ORDER BY link_id DESC LIMIT 1),
                EXISTS (SELECT FROM batch OFFSET $6) AND $6 IS NOT NULL,
                COALESCE(ARRAY(SELECT link_id FROM marked ORDER BY link_id), ARRAY[]::uuid[])
         FROM page",
    )
    .bind(ws)
    .bind(change)
    .bind(node)
    .bind(via)
    .bind(after)
    .bind(limit)
    .bind(root)
    .fetch_one(&mut *conn)
    .await?;
    let pairs: Vec<(Uuid, Uuid)> = marked.into_iter().map(|id| (change, id)).collect();
    emit_change_events(conn, ws, "cause_opened", &pairs).await?;
    Ok((count, cursor, more))
}

async fn finish(conn: &mut PgConnection, ws: Uuid, change: Uuid) -> Result<bool, Error> {
    Ok(sqlx::query_scalar(
        "UPDATE knowledge_changes SET complete=NOT EXISTS (
            SELECT FROM knowledge_walk WHERE workspace_id=$1 AND change_id=$2 AND NOT done)
         WHERE workspace_id=$1 AND change_id=$2 RETURNING complete",
    )
    .bind(ws)
    .bind(change)
    .fetch_one(conn)
    .await?)
}

pub(crate) struct Change<'a> {
    pub previous: Uuid,
    pub successor: Option<Uuid>,
    pub reason: Option<&'a str>,
    pub actor: Option<Uuid>,
    pub now: NaiveDateTime,
}

pub(crate) async fn record(
    conn: &mut PgConnection,
    ws: Uuid,
    event: Change<'_>,
) -> Result<Option<Uuid>, Error> {
    let kind = match (event.successor, event.actor) {
        (Some(_), _) => "replaced",
        (_, Some(_)) => "retired",
        _ => "expired",
    };
    let change = Uuid::now_v7();
    let series: Option<Uuid> = sqlx::query_scalar(
        "INSERT INTO knowledge_changes
            (workspace_id,change_id,kind,previous_id,successor_id,reason,actor,changed_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
         ON CONFLICT (workspace_id,previous_id,kind) DO NOTHING
         RETURNING (SELECT series_id FROM workspace_live_knowledge
                    WHERE workspace_id=$1 AND knowledge_id=$4)",
    )
    .bind(ws)
    .bind(change)
    .bind(kind)
    .bind(event.previous)
    .bind(event.successor)
    .bind(crate::nonempty(event.reason).unwrap_or(kind))
    .bind(event.actor)
    .bind(event.now)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(series) = series else {
        return if kind == "expired" {
            Ok(None)
        } else {
            Err(Error::Conflict(State::Inactive))
        };
    };
    let root = Endpoint::knowledge(series, event.previous);
    mark(conn, ws, change, &root, None, None).await?;
    finish(conn, ws, change).await?;
    Ok(Some(change))
}

pub(crate) fn check_limit(limit: i64) -> Result<(), Error> {
    if !(1..=100).contains(&limit) {
        return Err(Error::Invalid("expected limit 1..100"));
    }
    Ok(())
}

#[derive(Debug, Serialize)]
pub struct Progress {
    pub processed: i64,
    pub complete: bool,
}

pub async fn continue_change(
    conn: &mut PgConnection,
    ws: Uuid,
    change: Uuid,
    limit: i64,
) -> Result<Progress, Error> {
    check_limit(limit)?;
    graph_tx(conn, ws, async |tx| {
        let (complete, series, previous): (bool, Uuid, Uuid) = sqlx::query_as(
            "SELECT c.complete,k.series_id,c.previous_id FROM knowledge_changes c
             JOIN workspace_live_knowledge k ON k.workspace_id=c.workspace_id AND k.knowledge_id=c.previous_id
             WHERE c.workspace_id=$1 AND c.change_id=$2 FOR UPDATE OF c",
        )
        .bind(ws).bind(change)
        .fetch_optional(&mut *tx).await?.ok_or(Error::NotFound)?;
        let root = Endpoint::knowledge(series, previous);
        let mut processed = 0;
        let mut remaining = limit;
        while !complete && remaining > 0 {
            let next: Option<Cursor> = sqlx::query_as(
                "SELECT node,via_link_id,after_link FROM knowledge_walk
                 WHERE workspace_id=$1 AND change_id=$2 AND NOT done ORDER BY via_link_id LIMIT 1",
            )
            .bind(ws)
            .bind(change)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(next) = next else { break };
            let (count, cursor, more) =
                mark(tx, ws, change, &root, Some(&next), Some(remaining)).await?;
            sqlx::query(
                "UPDATE knowledge_walk SET after_link=$4, done=$5
                 WHERE workspace_id=$1 AND change_id=$2 AND node=$3",
            )
            .bind(ws)
            .bind(change)
            .bind(next.node)
            .bind(cursor)
            .bind(!more)
            .execute(&mut *tx)
            .await?;
            processed += count;
            remaining -= count.max(1);
        }
        let complete = complete || finish(tx, ws, change).await?;
        Ok(Progress {
            processed,
            complete,
        })
    }).await
}

pub async fn expire(
    conn: &mut PgConnection,
    ws: Uuid,
    now: NaiveDateTime,
    limit: i64,
) -> Result<Vec<Uuid>, Error> {
    check_limit(limit)?;
    graph_tx(conn, ws, async |tx| {
        let due = sqlx::query_scalar(
            "SELECT knowledge_id FROM workspace_live_knowledge k
             WHERE workspace_id=$1 AND retired_at IS NULL AND superseded_by IS NULL AND valid_until <= $2
             AND NOT EXISTS (SELECT FROM knowledge_changes c
                 WHERE c.workspace_id=$1 AND c.previous_id=k.knowledge_id AND c.kind='expired')
             ORDER BY valid_until,knowledge_id LIMIT $3 FOR UPDATE SKIP LOCKED",
        ).bind(ws).bind(now).bind(limit).fetch_all(&mut *tx).await?;
        let mut changes = Vec::new();
        for previous in due {
            if let Some(id) = record(
                tx,
                ws,
                Change {
                    previous,
                    successor: None,
                    reason: None,
                    actor: None,
                    now,
                },
            )
            .await?
            {
                changes.push(id);
            }
        }
        Ok(changes)
    }).await
}

pub async fn pending(conn: &mut PgConnection, workspace: Uuid) -> Result<Option<Uuid>, Error> {
    Ok(sqlx::query_scalar(
        "SELECT change_id FROM knowledge_changes WHERE workspace_id=$1 AND NOT complete
         ORDER BY change_id LIMIT 1",
    )
    .bind(workspace)
    .fetch_optional(conn)
    .await?)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, sqlx::FromRow)]
pub struct Hop {
    #[sqlx(rename = "hop_id")]
    pub link_id: Uuid,
    #[sqlx(rename = "hop_basis")]
    pub basis: Endpoint,
    pub scope: Option<String>,
    pub project_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, sqlx::FromRow)]
pub struct Cause {
    pub change_id: Uuid,
    pub kind: String,
    #[sqlx(rename = "change_reason")]
    pub reason: String,
    pub previous_id: Uuid,
    pub successor_id: Option<Uuid>,
    pub successor_scope: Option<String>,
    pub successor_project_id: Option<String>,
    pub via_link_id: Option<Uuid>,
    #[sqlx(skip)]
    pub path: Vec<Hop>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, sqlx::FromRow)]
pub struct Link {
    pub link_id: Uuid,
    pub dependent: Endpoint,
    pub dependent_scope: Option<String>,
    pub dependent_project_id: Option<String>,
    pub basis: Endpoint,
    pub basis_scope: Option<String>,
    pub basis_project_id: Option<String>,
    pub relation: Relation,
    pub reason: String,
    pub created_by: Uuid,
    pub created_at: NaiveDateTime,
    pub checked_by: Uuid,
    pub checked_at: NaiveDateTime,
    pub state: String,
    #[sqlx(skip)]
    pub causes: Vec<Cause>,
}

#[derive(Debug, Serialize)]
pub struct LinkPage {
    pub complete: bool,
    pub items: Vec<Link>,
    pub next_cursor: Option<(Uuid, Uuid)>,
}

/// A page counts (link, open cause) pairs, including one row for a link without causes.
pub async fn links(
    conn: &mut PgConnection,
    ws: Uuid,
    dependent: &Endpoint,
    after: Option<(Uuid, Uuid)>,
    limit: i64,
) -> Result<LinkPage, Error> {
    use sqlx::{FromRow, Row};
    check_limit(limit)?;
    dependent.validate()?;
    let (link, cause) = after.unwrap_or_default();
    let rows = sqlx::query(
        "WITH RECURSIVE status AS (
            SELECT NOT EXISTS (SELECT FROM knowledge_changes WHERE workspace_id=$1 AND NOT complete)
               AND NOT EXISTS (
                 SELECT FROM workspace_live_knowledge k
                 WHERE k.workspace_id=$1 AND retired_at IS NULL AND superseded_by IS NULL
                   AND valid_until <= now() AT TIME ZONE 'UTC'
                   AND NOT EXISTS (SELECT FROM knowledge_changes c WHERE c.workspace_id=$1
                       AND c.previous_id=k.knowledge_id AND c.kind='expired')
               ) AS complete
         ), page AS MATERIALIZED (
            SELECT l.*, a.change_id, a.via_link_id, a.basis AS original
            FROM knowledge_links l LEFT JOIN knowledge_link_causes a
              ON a.workspace_id=$1 AND a.link_id=l.link_id AND a.closed_at IS NULL
            WHERE l.workspace_id=$1 AND l.dependent=$2
              AND (l.link_id>$3 OR (l.link_id=$3 AND a.change_id>$4))
            ORDER BY l.link_id,a.change_id LIMIT $5::bigint + 1
         ), paths AS (
            SELECT link_id,change_id,link_id AS hop_id,original AS hop_basis,via_link_id,0 AS depth
            FROM (SELECT * FROM page ORDER BY link_id,change_id LIMIT $5) p WHERE change_id IS NOT NULL
            UNION ALL
            SELECT p.link_id,p.change_id,a.link_id,a.basis,a.via_link_id,p.depth+1
            FROM paths p JOIN knowledge_link_causes a ON a.workspace_id=$1
              AND a.change_id=p.change_id AND a.link_id=p.via_link_id
         )
         SELECT s.complete,p.*,c.kind,c.reason AS change_reason,c.previous_id,c.successor_id,
                d.scope AS dependent_scope,d.project_id AS dependent_project_id,
                b.scope AS basis_scope,b.project_id AS basis_project_id,
                n.scope AS successor_scope,n.project_id AS successor_project_id,
                t.hop_id,t.hop_basis,h.scope,h.project_id,
                CASE WHEN s.complete AND p.change_id IS NULL THEN 'current' ELSE 'review_required' END AS state
         FROM status s LEFT JOIN page p ON true
         LEFT JOIN knowledge_changes c ON c.workspace_id=$1 AND c.change_id=p.change_id
         LEFT JOIN paths t ON t.link_id=p.link_id AND t.change_id=p.change_id
         LEFT JOIN workspace_live_knowledge d ON d.workspace_id=$1 AND d.knowledge_id=
             CASE WHEN (p.dependent).owner='kioku' THEN (p.dependent).version::uuid END
         LEFT JOIN workspace_live_knowledge b ON b.workspace_id=$1 AND b.knowledge_id=
             CASE WHEN (p.basis).owner='kioku' THEN (p.basis).version::uuid END
         LEFT JOIN workspace_live_knowledge n ON n.workspace_id=$1 AND n.knowledge_id=c.successor_id
         LEFT JOIN workspace_live_knowledge h ON h.workspace_id=$1 AND h.knowledge_id=
             CASE WHEN (t.hop_basis).owner='kioku' THEN (t.hop_basis).version::uuid END
         ORDER BY p.link_id,p.change_id,t.depth DESC",
    ).bind(ws).bind(dependent).bind(link).bind(cause).bind(limit)
        .fetch_all(conn).await?;
    let mut result = LinkPage {
        complete: rows[0].try_get("complete")?,
        items: vec![],
        next_cursor: None,
    };
    let mut last = None;
    let mut count = 0;
    for row in rows {
        let Some(id) = row.try_get::<Option<Uuid>, _>("link_id")? else {
            break;
        };
        let change: Option<Uuid> = row.try_get("change_id")?;
        let key = (id, change.unwrap_or_default());
        let new_pair = last != Some(key);
        if new_pair && count == limit {
            result.next_cursor = last;
            break;
        }
        if result.items.last().is_none_or(|l| l.link_id != id) {
            result.items.push(Link::from_row(&row)?);
        }
        if change.is_some() {
            let causes = &mut result.items.last_mut().unwrap().causes;
            if new_pair {
                causes.push(Cause::from_row(&row)?);
            }
            causes.last_mut().unwrap().path.push(Hop::from_row(&row)?);
        }
        if new_pair {
            last = Some(key);
            count += 1;
        }
    }
    Ok(result)
}
