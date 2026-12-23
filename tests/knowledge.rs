use chrono::Utc;
use kioku::{
    active, history, insert, read, read_plan, retire, runtime_manifest, runtime_page, Error,
    Knowledge, Maturity, NewKnowledge, Scope, State,
};
use serde_json::{json, Value};
use sqlx::{Connection, PgConnection};
use std::future::Future;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_kioku");
const PROJECT: Scope = Scope::Project("project-a");

struct Db {
    conn: PgConnection,
    url: String,
    ws: Uuid,
}

async fn isolated<F: Future<Output = ()> + Send + 'static>(
    test: impl FnOnce(Db) -> F + Send + 'static,
) {
    let base = std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL is required; use a test PostgreSQL database");
    let schema = format!("test_{}", Uuid::now_v7().simple());
    let mut admin = PgConnection::connect(&base).await.unwrap();
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let sep = if base.contains('?') { '&' } else { '?' };
    let url = format!("{base}{sep}options[search_path]={schema}");
    // Join before propagating panics so failed assertions also release their schema.
    let expected = schema.clone();
    let outcome = tokio::spawn(async move {
        let mut conn = PgConnection::connect(&url).await.unwrap();
        let current: String = sqlx::query_scalar("SHOW search_path")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(current, expected);
        let output = Command::new(BIN)
            .arg("init")
            .env("KIOKU_DATABASE_URL", &url)
            .output()
            .unwrap();
        assert!(output.status.success(), "{:?}", output.stderr);
        assert!(output.stdout.is_empty());
        test(Db {
            conn,
            url,
            ws: Uuid::now_v7(),
        })
        .await;
    })
    .await;
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&mut admin)
        .await
        .unwrap();
    outcome.unwrap();
}

fn note() -> NewKnowledge<'static> {
    NewKnowledge {
        id: None,
        actor: Uuid::now_v7(),
        kind: "decision",
        title: "Первое решение",
        summary: "Кратко",
        body: "Текст",
        scope: PROJECT,
        plan_id: None,
        run_id: None,
        maturity: Maturity::Consolidated,
        supersedes: None,
        applies_to: None,
        applicability_ref: None,
        source_kind: None,
        source_ref: None,
        source_revision: None,
        change_reason: None,
        valid_from: None,
        valid_until: None,
        confirmed_by: None,
        confirmed_at: None,
        now: Utc::now().naive_utc(),
    }
}

fn ids(rows: &[Knowledge]) -> Vec<Uuid> {
    rows.iter().map(|r| r.id).collect()
}

#[tokio::test]
async fn lifecycle() {
    isolated(|Db { mut conn, ws, url }| async move {
        let first = insert(&mut conn, ws, note()).await.unwrap();
        assert_eq!(first.get_version_num(), 7);
        let result = Command::new(BIN)
            .arg("init")
            .env("KIOKU_DATABASE_URL", url)
            .output()
            .unwrap();
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("already exists"));
        let second = Uuid::from_u128(2);
        assert_eq!(
            insert(
                &mut conn,
                ws,
                NewKnowledge {
                    id: Some(second),
                    supersedes: Some(first),
                    ..note()
                }
            )
            .await
            .unwrap(),
            second
        );
        let reviewer = Uuid::now_v7();
        let from = "2026-01-01T00:00:00".parse().unwrap();
        let until = "2026-02-01T00:00:00".parse().unwrap();
        let third = insert(
            &mut conn,
            ws,
            NewKnowledge {
                supersedes: Some(second),
                title: "Последнее",
                applies_to: Some("direction"),
                applicability_ref: Some("ops"),
                source_kind: Some("git"),
                source_ref: Some("repo"),
                source_revision: Some("abc123"),
                change_reason: Some("review"),
                valid_from: Some(from),
                valid_until: Some(until),
                confirmed_by: Some(reviewer),
                confirmed_at: Some(from),
                ..note()
            },
        )
        .await
        .unwrap();
        assert!(matches!(
            active(&mut conn, ws, first).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            retire(&mut conn, ws, first, note().now).await,
            Err(Error::Conflict(State::Superseded))
        ));
        let live = read(&mut conn, ws, PROJECT, &["decision".into()], None)
            .await
            .unwrap();
        assert_eq!(ids(&live), [third]);
        let check_revision = |row: &Knowledge| {
            assert_eq!(row.series_id, first);
            assert_eq!(row.applies_to, "direction");
            assert_eq!(row.applicability_ref.as_deref(), Some("ops"));
            assert_eq!(row.source_kind.as_deref(), Some("git"));
            assert_eq!(row.source_ref.as_deref(), Some("repo"));
            assert_eq!(row.source_revision.as_deref(), Some("abc123"));
            assert_eq!(row.change_reason.as_deref(), Some("review"));
            assert_eq!(row.valid_from, Some(from));
            assert_eq!(row.valid_until, Some(until));
            assert_eq!(row.confirmed_by, Some(reviewer));
            assert_eq!(row.confirmed_at, Some(from));
        };
        check_revision(&live[0]);
        check_revision(&active(&mut conn, ws, third).await.unwrap());
        let now = note().now;
        assert_eq!(
            retire(&mut conn, ws, third, now).await.unwrap(),
            ("decision".into(), "Последнее".into())
        );
        assert!(matches!(
            retire(&mut conn, ws, third, now).await,
            Err(Error::Conflict(State::Retired))
        ));
        assert!(matches!(
            insert(
                &mut conn,
                ws,
                NewKnowledge {
                    supersedes: Some(third),
                    ..note()
                }
            )
            .await,
            Err(Error::Conflict(State::Inactive))
        ));
        assert!(read(&mut conn, ws, PROJECT, &["decision".into()], None)
            .await
            .unwrap()
            .is_empty());
        for id in [first, second, third] {
            let chain = history(&mut conn, ws, id).await.unwrap();
            assert_eq!(ids(&chain), [first, second, third]);
            assert!(chain.iter().all(|row| row.series_id == first));
            assert_eq!(chain[0].applies_to, "project");
            assert_eq!(chain[0].applicability_ref, None);
            check_revision(&chain[2]);
            assert_eq!(chain[0].superseded_by, Some(second));
            assert_eq!(chain[1].superseded_by, Some(third));
            assert!(chain[2].retired_at.is_some());
        }
    })
    .await;
}

#[tokio::test]
async fn revision_validation_and_defaults() {
    isolated(|Db { mut conn, ws, .. }| async move {
        let now = note().now;
        for applies_to in ["direction", "industry"] {
            for applicability_ref in [None, Some(""), Some(" \t")] {
                let row = NewKnowledge {
                    applies_to: Some(applies_to),
                    applicability_ref,
                    ..note()
                };
                assert!(matches!(
                    insert(&mut conn, ws, row).await,
                    Err(Error::Invalid(_))
                ));
            }
        }
        for row in [
            NewKnowledge {
                applies_to: Some("workspace"),
                ..note()
            },
            NewKnowledge {
                source_kind: Some("file"),
                ..note()
            },
            NewKnowledge {
                source_ref: Some("repo"),
                ..note()
            },
            NewKnowledge {
                source_revision: Some("abc"),
                source_kind: Some(" "),
                ..note()
            },
            NewKnowledge {
                confirmed_by: Some(Uuid::now_v7()),
                ..note()
            },
            NewKnowledge {
                confirmed_at: Some(now),
                ..note()
            },
            NewKnowledge {
                valid_from: Some(now),
                valid_until: Some(now),
                ..note()
            },
            NewKnowledge {
                valid_from: Some(now),
                valid_until: Some(now - chrono::Duration::seconds(1)),
                ..note()
            },
        ] {
            assert!(matches!(
                insert(&mut conn, ws, row).await,
                Err(Error::Invalid(_))
            ));
        }
        let id = insert(
            &mut conn,
            ws,
            NewKnowledge {
                applies_to: Some("project"),
                applicability_ref: Some(" "),
                source_kind: Some(""),
                source_ref: Some(" "),
                source_revision: Some(""),
                change_reason: Some("\n"),
                valid_until: Some(now),
                ..note()
            },
        )
        .await
        .unwrap();
        let saved = active(&mut conn, ws, id).await.unwrap();
        assert_eq!(saved.applies_to, "project");
        assert!(saved.applicability_ref.is_none());
        assert!(saved.source_kind.is_none() && saved.source_ref.is_none());
        assert!(saved.source_revision.is_none() && saved.change_reason.is_none());
        assert!(saved.valid_from.is_none() && saved.valid_until.is_some());

        // An existing row after backfilling only the mandatory series ID.
        let old = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO workspace_live_knowledge
             (workspace_id, knowledge_id, series_id, kind, title,
              created_by_account_id, created_at, updated_at)
             VALUES ($1,$2,$2,'decision','legacy',$3,$4,$4)",
        )
        .bind(ws)
        .bind(old)
        .bind(note().actor)
        .bind(now)
        .execute(&mut conn)
        .await
        .unwrap();
        let rows = read(&mut conn, ws, Scope::Workspace, &["decision".into()], None)
            .await
            .unwrap();
        assert_eq!(ids(&rows), [old]);
        let row = &rows[0];
        assert_eq!(row.series_id, old);
        assert_eq!(row.applies_to, "project");
        assert!(row.applicability_ref.is_none() && row.source_kind.is_none());
        assert!(row.source_ref.is_none() && row.source_revision.is_none());
        assert!(
            row.change_reason.is_none() && row.valid_from.is_none() && row.valid_until.is_none()
        );
        assert!(row.confirmed_by.is_none() && row.confirmed_at.is_none());
    })
    .await;
}

#[tokio::test]
async fn competing_replacements() {
    isolated(|Db { mut conn, ws, url }| async move {
        let mut other = PgConnection::connect(&url).await.unwrap();
        let id = insert(&mut conn, ws, note()).await.unwrap();
        let replace = || NewKnowledge {
            supersedes: Some(id),
            ..note()
        };
        let (a, b) = tokio::join!(
            insert(&mut conn, ws, replace()),
            insert(&mut other, ws, replace())
        );
        assert!(matches!(
            (a, b),
            (Ok(_), Err(Error::Conflict(State::Inactive)))
                | (Err(Error::Conflict(State::Inactive)), Ok(_))
        ));
        let chain = history(&mut conn, ws, id).await.unwrap();
        assert_eq!(chain.len(), 2);
        assert!(chain.iter().all(|row| row.series_id == id));
        assert_eq!(
            read(&mut conn, ws, PROJECT, &["decision".into()], None)
                .await
                .unwrap()
                .len(),
            1
        );
    })
    .await;
}

#[tokio::test]
async fn workspace_isolation() {
    isolated(|Db { mut conn, ws, .. }| async move {
        let id = insert(&mut conn, ws, note()).await.unwrap();
        let foreign = Uuid::now_v7();
        assert!(
            read(&mut conn, foreign, PROJECT, &["decision".into()], None)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(runtime_page(&mut conn, foreign, PROJECT, &[id])
            .await
            .unwrap()
            .is_empty());
        for target in [id, Uuid::now_v7()] {
            assert!(matches!(
                active(&mut conn, foreign, target).await,
                Err(Error::NotFound)
            ));
            assert!(matches!(
                history(&mut conn, foreign, target).await,
                Err(Error::NotFound)
            ));
            assert!(matches!(
                retire(&mut conn, foreign, target, note().now).await,
                Err(Error::NotFound)
            ));
            assert!(matches!(
                insert(
                    &mut conn,
                    foreign,
                    NewKnowledge {
                        supersedes: Some(target),
                        ..note()
                    }
                )
                .await,
                Err(Error::Conflict(State::Inactive))
            ));
        }
        assert_eq!(active(&mut conn, ws, id).await.unwrap().superseded_by, None);
        assert!(
            read(&mut conn, foreign, PROJECT, &["decision".into()], None)
                .await
                .unwrap()
                .is_empty()
        );
    })
    .await;
}

#[tokio::test]
async fn caller_rollback_and_published_protection() {
    isolated(|Db { mut conn, ws, .. }| async move {
        let id = insert(&mut conn, ws, note()).await.unwrap();
        let demotion = insert(
            &mut conn,
            ws,
            NewKnowledge {
                supersedes: Some(id),
                maturity: Maturity::Raw,
                ..note()
            },
        )
        .await;
        assert!(matches!(demotion, Err(Error::Conflict(State::Published))));
        assert_eq!(active(&mut conn, ws, id).await.unwrap().superseded_by, None);
        let mut tx = conn.begin().await.unwrap();
        let next = insert(
            &mut tx,
            ws,
            NewKnowledge {
                supersedes: Some(id),
                ..note()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            history(&mut tx, ws, id).await.unwrap()[0].superseded_by,
            Some(next)
        );
        tx.rollback().await.unwrap();
        assert_eq!(active(&mut conn, ws, id).await.unwrap().superseded_by, None);
        assert!(matches!(
            history(&mut conn, ws, next).await,
            Err(Error::NotFound)
        ));
        let err = insert(
            &mut conn,
            ws,
            NewKnowledge {
                id: Some(id),
                ..note()
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::Storage(_)));
        assert_eq!(err.to_string(), "knowledge storage failure");
    })
    .await;
}

#[tokio::test]
async fn scope_plan_and_runtime() {
    isolated(|Db { mut conn, ws, .. }| async move {
        let kinds = ["decision".into()];
        let common = insert(
            &mut conn,
            ws,
            NewKnowledge {
                applies_to: Some("industry"),
                applicability_ref: Some("other"),
                ..note()
            },
        )
        .await
        .unwrap();
        let another = insert(
            &mut conn,
            ws,
            NewKnowledge {
                plan_id: Some("b"),
                ..note()
            },
        )
        .await
        .unwrap();
        let local = insert(
            &mut conn,
            ws,
            NewKnowledge {
                plan_id: Some("a"),
                ..note()
            },
        )
        .await
        .unwrap();
        let raw = insert(
            &mut conn,
            ws,
            NewKnowledge {
                plan_id: Some("a"),
                run_id: Some("run"),
                applies_to: Some("direction"),
                applicability_ref: Some("other"),
                maturity: Maturity::Raw,
                ..note()
            },
        )
        .await
        .unwrap();
        let orphan = insert(
            &mut conn,
            ws,
            NewKnowledge {
                maturity: Maturity::Raw,
                ..note()
            },
        )
        .await
        .unwrap();
        let global = insert(
            &mut conn,
            ws,
            NewKnowledge {
                scope: Scope::Workspace,
                ..note()
            },
        )
        .await
        .unwrap();
        let log = insert(
            &mut conn,
            ws,
            NewKnowledge {
                kind: "changelog",
                ..note()
            },
        )
        .await
        .unwrap();
        let saved = active(&mut conn, ws, raw).await.unwrap();
        assert_eq!(saved.project_id.as_deref(), Some("project-a"));
        assert_eq!(saved.run_id.as_deref(), Some("run"));
        assert_eq!(saved.plan_id.as_deref(), Some("a"));
        assert_eq!(saved.owner_account_id, None);
        assert_eq!(
            ids(&read(&mut conn, ws, PROJECT, &kinds, None).await.unwrap()),
            [local, another, common]
        );
        assert_eq!(
            ids(&read(&mut conn, ws, PROJECT, &kinds, Some("a"))
                .await
                .unwrap()),
            [raw, local, common]
        );
        assert_eq!(
            ids(&read(&mut conn, ws, PROJECT, &kinds, Some("b"))
                .await
                .unwrap()),
            [another, common]
        );
        assert_eq!(
            ids(&read(&mut conn, ws, Scope::Workspace, &kinds, None)
                .await
                .unwrap()),
            [global]
        );
        assert!(read(&mut conn, ws, Scope::Project("other"), &kinds, None)
            .await
            .unwrap()
            .is_empty());
        let plan = read_plan(&mut conn, ws, PROJECT, &kinds, "a", None)
            .await
            .unwrap();
        assert_eq!(ids(&plan), [local, raw]);
        assert_eq!(plan[1].applies_to, "direction");
        assert_eq!(plan[1].series_id, raw);
        assert_eq!(
            ids(&read_plan(&mut conn, ws, PROJECT, &kinds, "a", Some(local))
                .await
                .unwrap()),
            [raw]
        );
        let run_only = insert(
            &mut conn,
            ws,
            NewKnowledge {
                run_id: Some("run"),
                applies_to: Some("industry"),
                applicability_ref: Some("other"),
                ..note()
            },
        )
        .await
        .unwrap();
        let manifest = runtime_manifest(&mut conn, ws, PROJECT).await.unwrap();
        assert_eq!(manifest.len(), 1);
        assert_eq!(manifest[0].id, common);
        assert_eq!(manifest[0].series_id, common);
        assert_eq!(manifest[0].applies_to, "industry");
        let page = runtime_page(
            &mut conn,
            ws,
            PROJECT,
            &[raw, local, log, common, global, orphan, run_only],
        )
        .await
        .unwrap();
        assert_eq!(ids(&page), [common]);
        assert_eq!(page[0].applicability_ref.as_deref(), Some("other"));
        assert_eq!(page[0].updated_at, manifest[0].updated_at);
    })
    .await;
}

struct Session {
    child: Child,
    output: BufReader<std::process::ChildStdout>,
}

impl Session {
    fn start(db: Option<&Db>) -> Self {
        let mut cmd = Command::new(BIN);
        cmd.env_remove("KIOKU_DATABASE_URL")
            .env_remove("KIOKU_WORKSPACE")
            .env_remove("KIOKU_ACTOR");
        if let Some(db) = db {
            cmd.env("KIOKU_DATABASE_URL", &db.url)
                .env("KIOKU_WORKSPACE", db.ws.to_string())
                .env("KIOKU_ACTOR", Uuid::now_v7().to_string());
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        let mut s = Self { child, output };
        assert_eq!(s.request("tools/list", json!({}))["error"]["code"], -32002);
        let init = s.request(
            "initialize",
            json!({"protocolVersion":"2025-06-18","capabilities":{},
            "clientInfo":{"name":"test","version":"1"}}),
        );
        assert_eq!(init["result"]["serverInfo"]["name"], "kioku");
        s.send(json!({"jsonrpc":"2.0","method":"notifications/initialized"}));
        s
    }

    fn send(&mut self, msg: Value) {
        writeln!(self.child.stdin.as_mut().unwrap(), "{msg}").unwrap();
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        self.send(json!({"jsonrpc":"2.0","id":7,"method":method,"params":params}));
        let mut line = String::new();
        self.output.read_line(&mut line).unwrap();
        let reply: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(reply["id"], 7);
        reply
    }

    fn call(&mut self, name: &str, args: Value) -> Value {
        let reply = self.request("tools/call", json!({"name":name,"arguments":args}));
        assert_eq!(reply["result"]["isError"], false, "{reply}");
        serde_json::from_str(reply["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
    }

    fn finish(mut self) {
        assert!(self.child.wait().unwrap().success());
        assert!(self.output.fill_buf().unwrap().is_empty());
    }
}

#[tokio::test]
async fn stdio_without_database() {
    isolated(|_| async move {
        let mut s = Session::start(None);
        let tools = s.request("tools/list", json!({}));
        assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 1);
        assert_eq!(s.call("kioku_status", json!({}))["configured"], false);
        assert_eq!(
            s.request(
                "tools/call",
                json!({"name":"kioku_history","arguments":{"id":Uuid::now_v7(),"budget":512}})
            )["error"]["code"],
            -32602
        );
        s.finish();
    })
    .await;
}

#[tokio::test]
async fn stdio_lifecycle_and_budget() {
    isolated(|db| async move {
        let mut s = Session::start(Some(&db));
        assert_eq!(
            s.request("tools/list", json!({}))["result"]["tools"]
                .as_array()
                .unwrap()
                .len(),
            5
        );
        let mut write = json!({"scope":"workspace","kind":"decision","title":"я".repeat(160),
            "summary":"Образец","body":"ё".repeat(400),"plan_id":"a"});
        for invalid in [
            json!({"applies_to":"direction"}),
            json!({"applies_to":"industry","applicability_ref":"  "}),
            json!({"source_ref":"repo"}),
            json!({"valid_from":"2026-01-01"}),
            json!({"valid_until":false}),
            json!({"confirmed_by":"invalid"}),
            json!({"confirmed_at":"2026-01-01T00:00:00Z"}),
        ] {
            let mut args = write.clone();
            args.as_object_mut()
                .unwrap()
                .extend(invalid.as_object().unwrap().clone());
            let reply = s.request("tools/call", json!({"name":"kioku_write","arguments":args}));
            assert_eq!(reply["result"]["isError"], true);
        }
        let first = s.call("kioku_write", write.clone());
        assert_eq!(first["maturity"], "raw");
        let mut filter = json!({"scope":"workspace","kinds":["decision"],"budget":65536});
        assert_eq!(s.call("kioku_read", filter.clone())["items"], json!([]));
        filter["plan_id"] = json!("a");
        let read = s.call("kioku_read", filter.clone());
        assert_eq!(read["untrusted"], true);
        assert_eq!(read["truncated"], false);
        assert_eq!(read["items"][0]["id"], first["knowledge_id"]);
        assert_eq!(read["items"][0]["series_id"], first["knowledge_id"]);
        assert_eq!(read["items"][0]["applies_to"], "project");
        for budget in [256, read.to_string().len() - 1] {
            filter["budget"] = json!(budget);
            let small = s.call("kioku_read", filter.clone());
            assert!(small.to_string().len() <= budget);
            assert_eq!(small["truncated"], true);
            assert_eq!(small["items"], json!([]));
        }
        let mut metadata = json!({
            "applies_to":"industry","applicability_ref":"energy",
            "source_kind":"git","source_ref":"repo","source_revision":"abc123",
            "change_reason":"review","valid_from":"2026-01-01T03:00:00+03:00",
            "valid_until":"2026-02-01T00:00:00Z","confirmed_by":Uuid::now_v7(),
            "confirmed_at":"2026-01-02T00:00:00.123456Z"
        });
        write
            .as_object_mut()
            .unwrap()
            .extend(metadata.as_object().unwrap().clone());
        metadata["valid_from"] = json!("2026-01-01T00:00:00Z");
        write["supersedes"] = first["knowledge_id"].clone();
        let second = s.call("kioku_write", write);
        filter["budget"] = json!(65536);
        let updated = s.call("kioku_read", filter);
        assert_eq!(updated["items"][0]["id"], second["knowledge_id"]);
        assert_eq!(updated["items"][0]["series_id"], first["knowledge_id"]);
        s.call("kioku_retire", json!({"id":second["knowledge_id"]}));
        let h = s.call(
            "kioku_history",
            json!({"id":second["knowledge_id"],"budget":65536}),
        );
        assert_eq!(h["untrusted"], true);
        assert_eq!(h["items"][0]["superseded_by"], second["knowledge_id"]);
        assert!(h["items"][1]["retired_at"].is_string());
        assert_eq!(h["items"][1]["series_id"], first["knowledge_id"]);
        for (key, expected) in metadata.as_object().unwrap() {
            assert_eq!(&updated["items"][0][key], expected);
            assert_eq!(h["items"][0][key], read["items"][0][key]);
            assert_eq!(&h["items"][1][key], expected);
        }
        let small = s.call(
            "kioku_history",
            json!({"id":first["knowledge_id"],"budget":256}),
        );
        assert_eq!(small["truncated"], true);
        assert!(small.to_string().len() <= 256);
        s.finish();
    })
    .await;
}

#[tokio::test]
async fn stdio_rejects_demotion_and_overrides() {
    isolated(|mut db| async move {
        let id = insert(&mut db.conn, db.ws, note()).await.unwrap();
        let mut s = Session::start(Some(&db));
        let write = json!({"scope":"project","project_id":"project-a","kind":"decision",
            "title":"Raw","summary":"test","supersedes":id});
        for (k, v) in [
            ("workspace_id", json!(Uuid::now_v7())),
            ("series_id", json!(Uuid::now_v7())),
            ("workspace", json!(db.ws)),
            ("actor", json!(db.ws)),
            ("maturity", json!("consolidated")),
            ("title", json!("я".repeat(161))),
            ("summary", json!("x".repeat(601))),
            ("body", json!("x".repeat(40001))),
        ] {
            let mut args = write.clone();
            args[k] = v;
            assert_eq!(
                s.request("tools/call", json!({"name":"kioku_write","arguments":args}))["error"]
                    ["code"],
                -32602
            );
        }
        let reply = s.request(
            "tools/call",
            json!({"name":"kioku_write","arguments":write}),
        );
        assert_eq!(reply["result"]["isError"], true);
        assert!(reply["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("consolidated"));
        s.finish();
        assert_eq!(
            active(&mut db.conn, db.ws, id).await.unwrap().maturity,
            Maturity::Consolidated
        );
        assert_eq!(history(&mut db.conn, db.ws, id).await.unwrap().len(), 1);
    })
    .await;
}

#[tokio::test]
async fn plan_continuation_after_full_page() {
    isolated(|Db { mut conn, ws, .. }| async move {
        let kinds = ["decision".into()];
        let mut tx = conn.begin().await.unwrap();
        let now = note().now;
        for i in 1..=102 {
            insert(
                &mut tx,
                ws,
                NewKnowledge {
                    id: Some(Uuid::from_u128(i)),
                    plan_id: Some("p"),
                    now,
                    ..note()
                },
            )
            .await
            .unwrap();
        }
        let first = read_plan(&mut tx, ws, PROJECT, &kinds, "p", None)
            .await
            .unwrap();
        assert_eq!(first.len(), 101);
        let next = read_plan(&mut tx, ws, PROJECT, &kinds, "p", Some(first[99].id))
            .await
            .unwrap();
        assert_eq!(ids(&next), [first[100].id, Uuid::from_u128(102)]);
        let recent = read(&mut tx, ws, PROJECT, &kinds, None).await.unwrap();
        assert_eq!(recent.len(), 101);
        assert_eq!(recent[0].id, Uuid::from_u128(102));
        tx.rollback().await.unwrap();
    })
    .await;
}
