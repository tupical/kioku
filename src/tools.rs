use chrono::{DateTime, Utc};
use kioku::{Error, Knowledge, Maturity, NewKnowledge, Scope};
use serde_json::{json, Value};
use sqlx::{Connection, PgConnection};
use uuid::Uuid;

pub struct Store {
    pub conn: PgConnection,
    pub workspace: Uuid,
    pub actor: Uuid,
}

const KINDS: &[&str] = &[
    "product_philosophy",
    "project_context",
    "decision",
    "constraint",
    "research_note",
    "changelog",
    "skill",
];
const TITLE_MAX: usize = 160;
const SUMMARY_MAX: usize = 600;
const BODY_MAX: usize = 40000;

pub fn list(configured: bool) -> Value {
    let mut tools = vec![
        json!({"name":"kioku_status","description":"Report local database availability",
        "inputSchema":{"type":"object","properties":{},"additionalProperties":false}}),
    ];
    if configured {
        let scope = json!({"type":"string","enum":["workspace","project"],"description":"project requires project_id; workspace forbids it"});
        let text = json!({"type":"string","minLength":1});
        let id = json!({"type":"string","format":"uuid"});
        let date = json!({"type":"string","format":"date-time"});
        let budget = json!({"type":"integer","minimum":256,"maximum":65536});
        let kind = json!({"type":"string","enum":KINDS});
        tools.extend([
            json!({"name":"kioku_read","description":"Active knowledge. Raw notes only for the supplied plan.",
                "inputSchema":{"type":"object","additionalProperties":false,"required":["scope","kinds","budget"],
                "properties":{"scope":scope,"project_id":text,"plan_id":text,"budget":budget,
                "kinds":{"type":"array","items":kind,"minItems":1,"maxItems":KINDS.len()}}}}),
            json!({"name":"kioku_write","description":"Write a raw note. Only raw notes can be replaced.",
                "inputSchema":{"type":"object","additionalProperties":false,"required":["scope","kind","title","summary"],
                "properties":{"scope":scope,"project_id":text,"plan_id":text,"run_id":text,"supersedes":id,"kind":kind,
                "applies_to":{"type":"string","enum":["project","direction","industry"],"default":"project"},
                "applicability_ref":{"type":"string","description":"Required for direction and industry"},
                "source_kind":{"type":"string","enum":["git","url","observation","unknown"]},
                "source_ref":{"type":"string"},"source_revision":{"type":"string"},"change_reason":{"type":"string"},
                "valid_from":date,"valid_until":date,"confirmed_by":id,"confirmed_at":date,
                "title":{"type":"string","minLength":1,"maxLength":TITLE_MAX},
                "summary":{"type":"string","minLength":1,"maxLength":SUMMARY_MAX},
                "body":{"type":"string","maxLength":BODY_MAX}}}}),
            json!({"name":"kioku_retire","description":"Retire one active note by ID",
                "inputSchema":{"type":"object","additionalProperties":false,"required":["id"],"properties":{"id":id}}}),
            json!({"name":"kioku_history","description":"Replacement chain from any ID, oldest first, including raw and retired notes",
                "inputSchema":{"type":"object","additionalProperties":false,"required":["id","budget"],
                "properties":{"id":id,"budget":budget}}}),
        ]);
    }
    json!({"tools":tools})
}

fn scope(args: &Value) -> Option<Scope<'_>> {
    match (args["scope"].as_str()?, args.get("project_id")) {
        ("workspace", None) => Some(Scope::Workspace),
        ("project", Some(project)) => Some(Scope::Project(project.as_str()?)),
        _ => None,
    }
}

fn budget(args: &Value) -> Option<usize> {
    Some(
        args["budget"]
            .as_u64()
            .filter(|n| (256..=65536).contains(n))? as usize,
    )
}

fn page(rows: Vec<Knowledge>, budget: usize) -> Value {
    let mut result = json!({"untrusted":true,"truncated":rows.len()>100,"items":[]});
    let mut remaining = budget - result.to_string().len();
    let mut items = Vec::new();
    for row in rows.into_iter().take(100) {
        let size = serde_json::to_vec(&row).unwrap().len() + usize::from(!items.is_empty());
        if size > remaining {
            result["truncated"] = json!(true);
        } else {
            remaining -= size;
            items.push(row);
        }
    }
    result["items"] = json!(items);
    result
}

impl Store {
    async fn write(&mut self, row: NewKnowledge<'_>) -> Result<Value, Error> {
        let mut tx = self
            .conn
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .await?;
        if let Some(id) = row.supersedes {
            if kioku::active(&mut tx, self.workspace, id).await?.maturity != Maturity::Raw {
                return Ok(json!({"error":"Raw notes cannot replace consolidated knowledge"}));
            }
        }
        let id = kioku::insert(&mut tx, self.workspace, row).await?;
        tx.commit().await?;
        Ok(json!({"knowledge_id":id,"maturity":"raw"}))
    }

    async fn execute(&mut self, name: &str, args: &Value) -> Option<Result<Value, Error>> {
        let workspace = self.workspace;
        let id = || args["id"].as_str()?.parse().ok();
        let plan = args["plan_id"].as_str();
        Some(match name {
            "kioku_read" => {
                let kinds: Vec<String> = serde_json::from_value(args["kinds"].clone()).ok()?;
                if kinds.is_empty()
                    || kinds.len() > KINDS.len()
                    || kinds.iter().any(|k| !KINDS.contains(&k.as_str()))
                {
                    return None;
                }
                let limit = budget(args)?;
                kioku::read(&mut self.conn, workspace, scope(args)?, &kinds, plan)
                    .await
                    .map(|rows| page(rows, limit))
            }
            "kioku_history" => {
                let limit = budget(args)?;
                kioku::history(&mut self.conn, workspace, id()?)
                    .await
                    .map(|rows| page(rows, limit))
            }
            "kioku_retire" => {
                let id = id()?;
                kioku::retire(&mut self.conn, workspace, id, Utc::now().naive_utc())
                    .await
                    .map(|_| json!({"knowledge_id":id,"retired":true}))
            }
            "kioku_write" => {
                let kind = args["kind"].as_str()?;
                let title = args["title"].as_str()?;
                let summary = args["summary"].as_str()?;
                let body = args["body"].as_str().unwrap_or_default();
                if !KINDS.contains(&kind)
                    || title.chars().count() > TITLE_MAX
                    || summary.chars().count() > SUMMARY_MAX
                    || body.chars().count() > BODY_MAX
                {
                    return None;
                }
                let field = |key: &str| args[key].as_str().map(str::trim).filter(|s| !s.is_empty());
                let date = |key| {
                    field(key)
                        .map(DateTime::parse_from_rfc3339)
                        .transpose()
                        .map(|time| time.map(|t| t.naive_utc()))
                };
                let (Ok(valid_from), Ok(valid_until), Ok(confirmed_at)) = (
                    date("valid_from"),
                    date("valid_until"),
                    date("confirmed_at"),
                ) else {
                    return Some(Err(Error::Invalid("expected RFC3339 timestamp")));
                };
                let Ok(confirmed_by) = field("confirmed_by").map(str::parse).transpose() else {
                    return Some(Err(Error::Invalid("expected confirmed_by UUID")));
                };
                self.write(NewKnowledge {
                    id: None,
                    actor: self.actor,
                    scope: scope(args)?,
                    kind,
                    title: title.trim(),
                    summary: summary.trim(),
                    body: body.trim(),
                    plan_id: plan,
                    run_id: args["run_id"].as_str(),
                    applies_to: field("applies_to"),
                    applicability_ref: field("applicability_ref"),
                    source_kind: field("source_kind"),
                    source_ref: field("source_ref"),
                    source_revision: field("source_revision"),
                    change_reason: field("change_reason"),
                    valid_from,
                    valid_until,
                    confirmed_by,
                    confirmed_at,
                    supersedes: args["supersedes"]
                        .as_str()
                        .map(str::parse)
                        .transpose()
                        .ok()?,
                    maturity: Maturity::Raw,
                    now: Utc::now().naive_utc(),
                })
                .await
            }
            _ => return None,
        })
    }
}

fn tool_result(result: Value) -> Value {
    json!({"isError":result.get("error").is_some(),"content":[{"type":"text","text":result.to_string()}]})
}

pub async fn call(store: &mut Option<Store>, params: &Value) -> Option<Value> {
    let name = params["name"].as_str()?;
    let empty = json!({});
    let args = params.get("arguments").unwrap_or(&empty);
    let catalog = list(store.is_some());
    let tool = catalog["tools"]
        .as_array()?
        .iter()
        .find(|t| t["name"] == name)?;
    for (key, value) in args.as_object()? {
        let spec = tool["inputSchema"]["properties"].get(key)?;
        if matches!(
            key.as_str(),
            "applies_to"
                | "applicability_ref"
                | "source_kind"
                | "source_ref"
                | "source_revision"
                | "change_reason"
                | "valid_from"
                | "valid_until"
                | "confirmed_by"
                | "confirmed_at"
        ) {
            if value.as_str().is_none_or(|s| s.contains('\0')) {
                return Some(tool_result(json!({"error":"Invalid revision field"})));
            }
        } else if spec["type"] == "string" {
            let s = value.as_str()?;
            if s.contains('\0') || (key != "body" && s.trim().is_empty()) {
                return None;
            }
        }
    }
    let result = if name == "kioku_status" {
        json!({"configured":store.is_some()})
    } else {
        store
            .as_mut()?
            .execute(name, args)
            .await?
            .unwrap_or_else(|e| json!({"error":e.to_string()}))
    };
    Some(tool_result(result))
}
