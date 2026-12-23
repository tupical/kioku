//! Workspace knowledge storage. The caller owns authorization, resolved anchors
//! and the transaction, including audit, consent and incident links.
use chrono::NaiveDateTime;
use serde::Serialize;
use sqlx::PgConnection;
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("knowledge not found")]
    NotFound,
    #[error("knowledge conflict: {0:?}")]
    Conflict(State),
    #[error("knowledge storage failure")]
    Storage(#[from] sqlx::Error),
}

#[derive(Debug, PartialEq, Eq)]
pub enum State {
    /// No active replacement target in this workspace.
    Inactive,
    Retired,
    Superseded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::Type, Serialize)]
#[sqlx(type_name = "text", rename_all = "lowercase")]
#[serde(rename_all = "lowercase")]
pub enum Maturity {
    Raw,
    Consolidated,
}

#[derive(Clone, Copy)]
pub enum Scope<'a> {
    Workspace,
    Project(&'a str),
}

impl<'a> Scope<'a> {
    fn parts(self) -> (&'static str, Option<&'a str>) {
        match self {
            Self::Workspace => ("workspace", None),
            Self::Project(id) => ("project", Some(id)),
        }
    }
}

pub struct NewKnowledge<'a> {
    pub id: Option<Uuid>,
    pub actor: Uuid,
    pub kind: &'a str,
    pub title: &'a str,
    pub summary: &'a str,
    pub body: &'a str,
    pub scope: Scope<'a>,
    /// Effective plan, including the plan resolved from a run by the caller.
    pub plan_id: Option<&'a str>,
    pub run_id: Option<&'a str>,
    pub maturity: Maturity,
    pub supersedes: Option<Uuid>,
    pub now: NaiveDateTime,
}

#[derive(Debug, sqlx::FromRow, Serialize)]
pub struct Knowledge {
    #[sqlx(rename = "knowledge_id")]
    pub id: Uuid,
    pub kind: String,
    pub title: String,
    pub summary: String,
    pub body: String,
    pub scope: String,
    pub project_id: Option<String>,
    pub plan_id: Option<String>,
    pub run_id: Option<String>,
    pub maturity: Maturity,
    pub created_by_account_id: Uuid,
    pub owner_account_id: Option<Uuid>,
    pub created_at: NaiveDateTime,
    pub updated_at: NaiveDateTime,
    pub last_verified: NaiveDateTime,
    pub superseded_by: Option<Uuid>,
    pub retired_at: Option<NaiveDateTime>,
}

/// Known Cloud defect (K2): raw may supersede consolidated. The standalone
/// writer checks the target's maturity in a repeatable-read transaction before calling this function.
pub async fn insert(
    conn: &mut PgConnection,
    workspace: Uuid,
    row: NewKnowledge<'_>,
) -> Result<Uuid, Error> {
    let id = row.id.unwrap_or_else(Uuid::now_v7);
    let (scope, project) = row.scope.parts();
    // A single statement keeps replacement atomic even on an autocommit connection.
    sqlx::query_scalar(
        "WITH target AS (
            SELECT knowledge_id FROM workspace_live_knowledge
            WHERE workspace_id=$1 AND knowledge_id=$2
              AND retired_at IS NULL AND superseded_by IS NULL FOR UPDATE
         ), added AS (
            INSERT INTO workspace_live_knowledge
                (workspace_id, knowledge_id, kind, title, summary, body, scope, project_id,
                 plan_id, run_id, maturity, created_by_account_id, created_at, updated_at, last_verified)
            SELECT $1,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$14,$14
            WHERE $2::uuid IS NULL OR EXISTS (SELECT FROM target)
            RETURNING knowledge_id
         ), replaced AS (
            UPDATE workspace_live_knowledge SET superseded_by=added.knowledge_id
            FROM added WHERE workspace_id=$1 AND workspace_live_knowledge.knowledge_id=$2
         )
         SELECT knowledge_id FROM added",
    )
    .bind(workspace).bind(row.supersedes).bind(id)
    .bind(row.kind).bind(row.title).bind(row.summary).bind(row.body)
    .bind(scope).bind(project).bind(row.plan_id).bind(row.run_id)
    .bind(row.maturity).bind(row.actor).bind(row.now)
    .fetch_optional(conn).await?
    .ok_or(Error::Conflict(State::Inactive))
}

/// Returns the stored kind and title for the caller's audit.
pub async fn retire(
    conn: &mut PgConnection,
    workspace: Uuid,
    id: Uuid,
    now: NaiveDateTime,
) -> Result<(String, String), Error> {
    let retired = sqlx::query_as(
        "UPDATE workspace_live_knowledge SET retired_at=$3
         WHERE workspace_id=$1 AND knowledge_id=$2
           AND superseded_by IS NULL AND retired_at IS NULL RETURNING kind, title",
    )
    .bind(workspace)
    .bind(id)
    .bind(now)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(audit) = retired {
        return Ok(audit);
    }
    let state = sqlx::query_scalar(
        "SELECT retired_at IS NOT NULL FROM workspace_live_knowledge
         WHERE workspace_id=$1 AND knowledge_id=$2",
    )
    .bind(workspace)
    .bind(id)
    .fetch_optional(conn)
    .await?;
    Err(match state {
        None => Error::NotFound,
        Some(true) => Error::Conflict(State::Retired),
        Some(false) => Error::Conflict(State::Superseded),
    })
}

/// Stored anchors for authorization, including references no longer resolvable in Cloud.
pub async fn active(
    conn: &mut PgConnection,
    workspace: Uuid,
    id: Uuid,
) -> Result<Knowledge, Error> {
    sqlx::query_as(
        "SELECT * FROM workspace_live_knowledge WHERE workspace_id=$1 AND knowledge_id=$2
         AND retired_at IS NULL AND superseded_by IS NULL",
    )
    .bind(workspace)
    .bind(id)
    .fetch_optional(conn)
    .await?
    .ok_or(Error::NotFound)
}

/// Up to 100 active notes plus one lookahead row for the delivery layer.
pub async fn read(
    conn: &mut PgConnection,
    workspace: Uuid,
    scope: Scope<'_>,
    kinds: &[String],
    plan: Option<&str>,
) -> Result<Vec<Knowledge>, Error> {
    let (scope, project) = scope.parts();
    Ok(sqlx::query_as(
        "SELECT * FROM workspace_live_knowledge
         WHERE workspace_id=$1 AND scope=$2 AND project_id IS NOT DISTINCT FROM $3
           AND kind=ANY($4) AND retired_at IS NULL AND superseded_by IS NULL
           AND ($5::text IS NULL OR plan_id IS NULL OR plan_id=$5)
           AND (maturity='consolidated' OR plan_id=$5)
         ORDER BY updated_at DESC, knowledge_id DESC LIMIT 101",
    )
    .bind(workspace)
    .bind(scope)
    .bind(project)
    .bind(kinds)
    .bind(plan)
    .fetch_all(conn)
    .await?)
}

/// Exact plan only, in ascending ID order. Row 101 signals another page.
pub async fn read_plan(
    conn: &mut PgConnection,
    workspace: Uuid,
    scope: Scope<'_>,
    kinds: &[String],
    plan: &str,
    after: Option<Uuid>,
) -> Result<Vec<Knowledge>, Error> {
    let (scope, project) = scope.parts();
    Ok(sqlx::query_as(
        "SELECT * FROM workspace_live_knowledge
         WHERE workspace_id=$1 AND scope=$2 AND project_id IS NOT DISTINCT FROM $3
           AND kind=ANY($4) AND retired_at IS NULL AND superseded_by IS NULL
           AND plan_id=$5 AND ($6::uuid IS NULL OR knowledge_id>$6)
         ORDER BY knowledge_id LIMIT 101",
    )
    .bind(workspace)
    .bind(scope)
    .bind(project)
    .bind(kinds)
    .bind(plan)
    .bind(after)
    .fetch_all(conn)
    .await?)
}

const RUNTIME_ROWS: &str = "FROM workspace_live_knowledge
         WHERE workspace_id=$1 AND scope=$2 AND project_id IS NOT DISTINCT FROM $3
           AND maturity='consolidated' AND retired_at IS NULL AND superseded_by IS NULL
           AND plan_id IS NULL AND run_id IS NULL AND kind NOT IN ('changelog','runtime_proposal')";

/// Run both runtime queries in the caller's repeatable-read snapshot.
pub async fn runtime_manifest(
    conn: &mut PgConnection,
    workspace: Uuid,
    scope: Scope<'_>,
) -> Result<Vec<(Uuid, NaiveDateTime)>, Error> {
    let (scope, project) = scope.parts();
    Ok(sqlx::query_as(&format!(
        "SELECT knowledge_id, updated_at {RUNTIME_ROWS} ORDER BY knowledge_id"
    ))
    .bind(workspace)
    .bind(scope)
    .bind(project)
    .fetch_all(conn)
    .await?)
}

/// Fetch a subset of the manifest, enforcing the filter even for arbitrary IDs.
pub async fn runtime_page(
    conn: &mut PgConnection,
    workspace: Uuid,
    scope: Scope<'_>,
    ids: &[Uuid],
) -> Result<Vec<Knowledge>, Error> {
    let (scope, project) = scope.parts();
    Ok(sqlx::query_as(&format!(
        "SELECT * {RUNTIME_ROWS} AND knowledge_id=ANY($4) ORDER BY knowledge_id"
    ))
    .bind(workspace)
    .bind(scope)
    .bind(project)
    .bind(ids)
    .fetch_all(conn)
    .await?)
}

/// Whole chain from any member, ordered by links even when timestamps tie.
pub async fn history(
    conn: &mut PgConnection,
    workspace: Uuid,
    id: Uuid,
) -> Result<Vec<Knowledge>, Error> {
    let rows = sqlx::query_as(
        "WITH RECURSIVE older(id, depth) AS (
            SELECT knowledge_id, 0 FROM workspace_live_knowledge WHERE workspace_id=$1 AND knowledge_id=$2
            UNION ALL
            SELECT k.knowledge_id, o.depth-1 FROM older o JOIN workspace_live_knowledge k
              ON k.workspace_id=$1 AND k.superseded_by=o.id
         ) CYCLE id SET looped USING path,
         newer(id, successor, depth) AS (
            SELECT knowledge_id, superseded_by, 0 FROM workspace_live_knowledge
              WHERE workspace_id=$1 AND knowledge_id=$2
            UNION ALL
            SELECT k.knowledge_id, k.superseded_by, n.depth+1 FROM newer n JOIN workspace_live_knowledge k
              ON k.workspace_id=$1 AND k.knowledge_id=n.successor
         ) CYCLE id SET looped USING path
         SELECT k.* FROM (
            SELECT id, depth FROM older WHERE depth<0 AND NOT looped
            UNION ALL SELECT id, depth FROM newer WHERE NOT looped
         ) chain JOIN workspace_live_knowledge k ON k.workspace_id=$1 AND k.knowledge_id=chain.id
         ORDER BY chain.depth, k.knowledge_id",
    ).bind(workspace).bind(id).fetch_all(conn).await?;
    if rows.is_empty() {
        Err(Error::NotFound)
    } else {
        Ok(rows)
    }
}
