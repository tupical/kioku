mod tools;
use serde_json::{json, Value};
use std::io::{self, BufRead, Read, Write};

use sqlx::{Connection, PgConnection};
use std::env;

#[derive(PartialEq)]
enum Phase {
    New,
    Negotiated,
    Ready,
}

fn error(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

async fn handle(
    store: &mut Option<tools::Store>,
    phase: &mut Phase,
    request: Value,
) -> Option<Value> {
    let id = &request["id"];
    let method = request["method"].as_str();
    if request["jsonrpc"] != "2.0"
        || method.is_none()
        || (request.get("id").is_some() && !(id.is_string() || id.is_i64() || id.is_u64()))
    {
        return Some(error(&Value::Null, -32600, "Invalid request"));
    }
    if request.get("id").is_none() {
        if method == Some("notifications/initialized") && *phase == Phase::Negotiated {
            *phase = Phase::Ready;
        }
        return None;
    }
    let params = &request["params"];
    let invalid = || Some(error(id, -32602, "Invalid params"));
    if request.get("params").is_some() && !params.is_object() {
        return invalid();
    }
    let result = match method {
        Some("initialize") if *phase == Phase::New => {
            let Some(version) = params["protocolVersion"].as_str() else {
                return invalid();
            };
            if !params["capabilities"].is_object()
                || !params["clientInfo"]["name"].is_string()
                || !params["clientInfo"]["version"].is_string()
            {
                return invalid();
            }
            let version = match version {
                "2024-11-05" => version,
                _ => "2025-06-18",
            };
            *phase = Phase::Negotiated;
            json!({"protocolVersion":version,"capabilities":{"tools":{}},
                "serverInfo":{"name":"kioku","version":env!("CARGO_PKG_VERSION")}})
        }
        Some("ping") => json!({}),
        _ if *phase != Phase::Ready => return Some(error(id, -32002, "Not initialized")),
        Some("tools/list") => tools::list(store.is_some()),
        Some("tools/call") => match tools::call(store, params).await {
            Some(value) => value,
            None => return invalid(),
        },
        _ => return Some(error(id, -32601, "Method not found")),
    };
    Some(json!({"jsonrpc":"2.0","id":id,"result":result}))
}

async fn connect() -> io::Result<PgConnection> {
    let url = env::var("KIOKU_DATABASE_URL")
        .map_err(|_| io::Error::other("KIOKU_DATABASE_URL required"))?;
    PgConnection::connect(&url)
        .await
        .map_err(|_| io::Error::other("Cannot connect to Kioku database"))
}

async fn init() -> io::Result<()> {
    let mut conn = connect().await?;
    let exists: bool =
        sqlx::query_scalar("SELECT to_regclass('workspace_live_knowledge') IS NOT NULL")
            .fetch_one(&mut conn)
            .await
            .map_err(|_| io::Error::other("Cannot inspect schema"))?;
    if exists {
        return Err(io::Error::other("workspace_live_knowledge already exists"));
    }
    sqlx::raw_sql(include_str!("../schema/standalone.sql"))
        .execute(&mut conn)
        .await
        .map_err(|_| io::Error::other("Cannot initialize standalone schema"))?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    match env::args_os().skip(1).collect::<Vec<_>>().as_slice() {
        [cmd] if cmd == "init" => return init().await,
        [] => (),
        _ => return Err(io::Error::other("Expected kioku or kioku init")),
    }
    let mut store = if env::var_os("KIOKU_DATABASE_URL").is_some() {
        let uuid = |key: &str| {
            env::var(key)
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| io::Error::other(format!("{key} must be a UUID")))
        };
        Some(tools::Store {
            workspace: uuid("KIOKU_WORKSPACE")?,
            actor: uuid("KIOKU_ACTOR")?,
            conn: connect().await?,
        })
    } else {
        None
    };
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    let mut phase = Phase::New;
    let mut line = Vec::new();
    const MAX_FRAME: u64 = 1024 * 1024;
    loop {
        line.clear();
        let count = input
            .by_ref()
            .take(MAX_FRAME + 1)
            .read_until(b'\n', &mut line)?;
        if count == 0 {
            return Ok(());
        }
        if count as u64 > MAX_FRAME {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "MCP frame exceeds 1 MiB",
            ));
        }
        let reply = match serde_json::from_slice(&line) {
            Ok(request) => handle(&mut store, &mut phase, request).await,
            Err(_) => Some(error(&Value::Null, -32700, "Parse error")),
        };
        if let Some(reply) = reply {
            writeln!(output, "{reply}")?;
            output.flush()?;
        }
    }
}
