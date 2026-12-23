//! Workspace knowledge storage. The caller owns authorization, resolved anchors
//! and the transaction, including audit, consent and incident links.
use chrono::NaiveDateTime;
use serde::Serialize;
use sqlx::PgConnection;
use uuid::Uuid;

mod delivery;
mod links;
pub use delivery::*;
pub use links::*;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("knowledge not found")]
    NotFound,
    #[error("knowledge conflict: {0:?}")]
    Conflict(State),
    #[error("invalid knowledge: {0}")]
    Invalid(&'static str),
    #[error("knowledge storage failure")]
    Storage(#[from] sqlx::Error),
}

#[derive(Debug, PartialEq, Eq)]
pub enum State {
    /// No active replacement target in this workspace.
    Inactive,
    Retired,
    Superseded,
    /// A raw note cannot replace consolidated knowledge.
    Published,
    ConfirmExistingLink(Uuid),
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
    pub applies_to: Option<&'a str>,
    pub applicability_ref: Option<&'a str>,
    pub source_kind: Option<&'a str>,
    pub source_ref: Option<&'a str>,
    pub source_revision: Option<&'a str>,
    pub change_reason: Option<&'a str>,
    pub valid_from: Option<NaiveDateTime>,
    pub valid_until: Option<NaiveDateTime>,
    pub confirmed_by: Option<Uuid>,
    pub confirmed_at: Option<NaiveDateTime>,
    pub now: NaiveDateTime,
}

fn serialize_utc<S: serde::Serializer>(
    time: &Option<NaiveDateTime>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    time.as_ref()
        .map(NaiveDateTime::and_utc)
        .serialize(serializer)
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
    pub series_id: Uuid,
    pub applies_to: String,
    pub applicability_ref: Option<String>,
    pub source_kind: Option<String>,
    pub source_ref: Option<String>,
    pub source_revision: Option<String>,
    pub change_reason: Option<String>,
    #[serde(serialize_with = "serialize_utc")]
    pub valid_from: Option<NaiveDateTime>,
    #[serde(serialize_with = "serialize_utc")]
    pub valid_until: Option<NaiveDateTime>,
    pub confirmed_by: Option<Uuid>,
    #[serde(serialize_with = "serialize_utc")]
    pub confirmed_at: Option<NaiveDateTime>,
}

fn nonempty(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|s| !s.is_empty())
}

/// Returns (knowledge ID, replacement change ID). Raw notes cannot replace consolidated knowledge.
pub async fn insert(
    conn: &mut PgConnection,
    workspace: Uuid,
    row: NewKnowledge<'_>,
) -> Result<(Uuid, Option<Uuid>), Error> {
    let applies_to = nonempty(row.applies_to).unwrap_or("project");
    let applicability_ref = nonempty(row.applicability_ref);
    match applies_to {
        "direction" | "industry" if applicability_ref.is_none() => {
            return Err(Error::Invalid("applicability_ref required"));
        }
        "project" | "direction" | "industry" => {}
        _ => return Err(Error::Invalid("unsupported applies_to")),
    }
    let source_kind = nonempty(row.source_kind);
    let source_ref = nonempty(row.source_ref);
    let source_revision = nonempty(row.source_revision);
    match source_kind {
        None if source_ref.is_some() || source_revision.is_some() => {
            return Err(Error::Invalid("source_kind required"));
        }
        None | Some("git" | "url" | "observation" | "unknown") => {}
        _ => return Err(Error::Invalid("unsupported source_kind")),
    }
    if matches!((row.valid_from, row.valid_until), (Some(from), Some(until)) if until <= from) {
        return Err(Error::Invalid("valid_until must be after valid_from"));
    }
    if row.confirmed_by.is_some() != row.confirmed_at.is_some() {
        return Err(Error::Invalid(
            "confirmed_by and confirmed_at must be supplied together",
        ));
    }
    let id = row.id.unwrap_or_else(Uuid::now_v7);
    let (scope, project) = row.scope.parts();
    graph_tx(conn, workspace, async |tx| {
        let added = sqlx::query_scalar(
            "WITH target AS (
                SELECT series_id FROM workspace_live_knowledge
                WHERE workspace_id=$1 AND knowledge_id=$2
                  AND retired_at IS NULL AND superseded_by IS NULL
                  AND ($12='consolidated' OR maturity='raw') FOR UPDATE
             ), added AS (
                INSERT INTO workspace_live_knowledge
                    (workspace_id, knowledge_id, kind, title, summary, body, scope, project_id,
                     plan_id, run_id, maturity, created_by_account_id, created_at, updated_at, last_verified,
                     series_id, applies_to, applicability_ref, source_kind, source_ref, source_revision,
                     change_reason, valid_from, valid_until, confirmed_by, confirmed_at)
                SELECT $1,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$14,$14,
                       COALESCE((SELECT series_id FROM target), $3),$15,$16,$17,$18,$19,$20,$21,$22,$23,$24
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
        .bind(applies_to).bind(applicability_ref)
        .bind(source_kind).bind(source_ref).bind(source_revision).bind(nonempty(row.change_reason))
        .bind(row.valid_from).bind(row.valid_until).bind(row.confirmed_by).bind(row.confirmed_at)
        .fetch_optional(&mut *tx).await?;
        if let Some(id) = added {
            let change = if let Some(previous) = row.supersedes {
                record(
                    tx,
                    workspace,
                    Change {
                        previous,
                        successor: Some(id),
                        reason: row.change_reason,
                        actor: Some(row.actor),
                        now: row.now,
                    },
                )
                .await?
            } else {
                None
            };
            return Ok((id, change));
        }
        // Maturity never changes in place, so an active target here was refused as published.
        let published = match row.supersedes {
            Some(target) => active(tx, workspace, target)
                .await
                .is_ok_and(|k| k.maturity == Maturity::Consolidated),
            None => false,
        };
        Err(Error::Conflict(if published {
            State::Published
        } else {
            State::Inactive
        }))
    }).await
}

/// Returns the stored kind, title and change ID for the caller's audit.
pub async fn retire(
    conn: &mut PgConnection,
    workspace: Uuid,
    id: Uuid,
    actor: Uuid,
    reason: Option<&str>,
    now: NaiveDateTime,
) -> Result<(String, String, Uuid), Error> {
    graph_tx(conn, workspace, async |tx| {
        let retired: Option<(String, String)> = sqlx::query_as(
            "UPDATE workspace_live_knowledge SET retired_at=$3
             WHERE workspace_id=$1 AND knowledge_id=$2
               AND superseded_by IS NULL AND retired_at IS NULL RETURNING kind, title",
        )
        .bind(workspace)
        .bind(id)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some((kind, title)) = retired {
            let change = record(
                tx,
                workspace,
                Change {
                    previous: id,
                    successor: None,
                    reason,
                    actor: Some(actor),
                    now,
                },
            )
            .await?
            .ok_or(Error::Conflict(State::Inactive))?;
            return Ok((kind, title, change));
        }
        let state = sqlx::query_scalar(
            "SELECT retired_at IS NOT NULL FROM workspace_live_knowledge
             WHERE workspace_id=$1 AND knowledge_id=$2",
        )
        .bind(workspace)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        Err(match state {
            None => Error::NotFound,
            Some(true) => Error::Conflict(State::Retired),
            Some(false) => Error::Conflict(State::Superseded),
        })
    })
    .await
}

/// Administrative lookup for authorization and replacement, independent of the validity window.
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

const VALID: &str = "(valid_from IS NULL OR valid_from <= now() AT TIME ZONE 'UTC')
         AND (valid_until IS NULL OR valid_until > now() AT TIME ZONE 'UTC')";

/// Up to 100 active notes plus one lookahead row for the delivery layer.
pub async fn read(
    conn: &mut PgConnection,
    workspace: Uuid,
    scope: Scope<'_>,
    kinds: &[String],
    plan: Option<&str>,
) -> Result<Vec<Knowledge>, Error> {
    let (scope, project) = scope.parts();
    Ok(sqlx::query_as(&format!(
        "SELECT * FROM workspace_live_knowledge
         WHERE workspace_id=$1 AND scope=$2 AND project_id IS NOT DISTINCT FROM $3
           AND kind=ANY($4) AND retired_at IS NULL AND superseded_by IS NULL AND {VALID}
           AND ($5::text IS NULL OR plan_id IS NULL OR plan_id=$5)
           AND (maturity='consolidated' OR plan_id=$5)
         ORDER BY updated_at DESC, knowledge_id DESC LIMIT 101"
    ))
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
    Ok(sqlx::query_as(&format!(
        "SELECT * FROM workspace_live_knowledge
         WHERE workspace_id=$1 AND scope=$2 AND project_id IS NOT DISTINCT FROM $3
           AND kind=ANY($4) AND retired_at IS NULL AND superseded_by IS NULL AND {VALID}
           AND plan_id=$5 AND ($6::uuid IS NULL OR knowledge_id>$6)
         ORDER BY knowledge_id LIMIT 101"
    ))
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

#[derive(Debug, sqlx::FromRow, Serialize)]
pub struct RuntimeEntry {
    #[sqlx(rename = "knowledge_id")]
    pub id: Uuid,
    pub updated_at: NaiveDateTime,
    pub series_id: Uuid,
    pub applies_to: String,
    pub applicability_ref: Option<String>,
    pub source_kind: Option<String>,
    pub source_ref: Option<String>,
    pub source_revision: Option<String>,
    pub change_reason: Option<String>,
    #[serde(serialize_with = "serialize_utc")]
    pub valid_from: Option<NaiveDateTime>,
    #[serde(serialize_with = "serialize_utc")]
    pub valid_until: Option<NaiveDateTime>,
    pub confirmed_by: Option<Uuid>,
    #[serde(serialize_with = "serialize_utc")]
    pub confirmed_at: Option<NaiveDateTime>,
}

/// Run both runtime queries in the caller's repeatable-read snapshot.
pub async fn runtime_manifest(
    conn: &mut PgConnection,
    workspace: Uuid,
    scope: Scope<'_>,
) -> Result<Vec<RuntimeEntry>, Error> {
    let (scope, project) = scope.parts();
    Ok(sqlx::query_as(&format!(
        "SELECT knowledge_id, updated_at, series_id, applies_to, applicability_ref,
                source_kind, source_ref, source_revision, change_reason,
                valid_from, valid_until, confirmed_by, confirmed_at
         {RUNTIME_ROWS} AND {VALID} ORDER BY knowledge_id"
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
        "SELECT * {RUNTIME_ROWS} AND {VALID} AND knowledge_id=ANY($4) ORDER BY knowledge_id"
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
