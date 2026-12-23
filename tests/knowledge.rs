use chrono::Utc;
use kioku::{
    active, confirm_link, continue_change, expire, history, insert, link, links, read, read_plan,
    retire, runtime_manifest, runtime_page, Endpoint, Error, Knowledge, Maturity, NewKnowledge,
    Relation, Scope, State,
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
        let first = insert(&mut conn, ws, note()).await.unwrap().0;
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
            .unwrap()
            .0,
            second
        );
        let reviewer = Uuid::now_v7();
        let from = "2026-01-01T00:00:00".parse().unwrap();
        let until = "2099-02-01T00:00:00".parse().unwrap();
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
        .unwrap()
        .0;
        assert!(matches!(
            active(&mut conn, ws, first).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            retire(&mut conn, ws, first, note().actor, None, note().now).await,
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
        let (kind, title, _) = retire(&mut conn, ws, third, note().actor, None, now)
            .await
            .unwrap();
        assert_eq!((kind, title), ("decision".into(), "Последнее".into()));
        assert!(matches!(
            retire(&mut conn, ws, third, note().actor, None, now).await,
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
        .unwrap()
        .0;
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
        let id = insert(&mut conn, ws, note()).await.unwrap().0;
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
        let id = insert(&mut conn, ws, note()).await.unwrap().0;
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
                retire(&mut conn, foreign, target, note().actor, None, note().now).await,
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
        let id = insert(&mut conn, ws, note()).await.unwrap().0;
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
        .unwrap()
        .0;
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
        .unwrap()
        .0;
        let another = insert(
            &mut conn,
            ws,
            NewKnowledge {
                plan_id: Some("b"),
                ..note()
            },
        )
        .await
        .unwrap()
        .0;
        let local = insert(
            &mut conn,
            ws,
            NewKnowledge {
                plan_id: Some("a"),
                ..note()
            },
        )
        .await
        .unwrap()
        .0;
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
        .unwrap()
        .0;
        let orphan = insert(
            &mut conn,
            ws,
            NewKnowledge {
                maturity: Maturity::Raw,
                ..note()
            },
        )
        .await
        .unwrap()
        .0;
        let global = insert(
            &mut conn,
            ws,
            NewKnowledge {
                scope: Scope::Workspace,
                ..note()
            },
        )
        .await
        .unwrap()
        .0;
        let log = insert(
            &mut conn,
            ws,
            NewKnowledge {
                kind: "changelog",
                ..note()
            },
        )
        .await
        .unwrap()
        .0;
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
        .unwrap()
        .0;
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
            9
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
            "valid_until":"2099-02-01T00:00:00Z","confirmed_by":Uuid::now_v7(),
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
        let id = insert(&mut db.conn, db.ws, note()).await.unwrap().0;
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

fn external(id: &str) -> Endpoint {
    Endpoint {
        owner: "external".into(),
        kind: "document".into(),
        id: id.into(),
        version: "revision-1".into(),
    }
}

impl Db {
    async fn root(&mut self) -> (Uuid, Endpoint) {
        let (id, change) = insert(&mut self.conn, self.ws, note()).await.unwrap();
        assert!(change.is_none());
        (id, Endpoint::knowledge(id, id))
    }

    async fn edge(&mut self, dependent: &Endpoint, basis: &Endpoint) -> Uuid {
        link(
            &mut self.conn,
            self.ws,
            dependent,
            basis,
            Relation::Basis,
            "test",
            note().actor,
        )
        .await
        .unwrap()
    }

    async fn remove(&mut self, id: Uuid) -> Uuid {
        retire(
            &mut self.conn,
            self.ws,
            id,
            note().actor,
            Some("withdrawn"),
            note().now,
        )
        .await
        .unwrap()
        .2
    }

    async fn page(&mut self, dependent: &Endpoint) -> kioku::LinkPage {
        links(&mut self.conn, self.ws, dependent, None, 100)
            .await
            .unwrap()
    }

    async fn step(&mut self, change: Uuid) -> kioku::Progress {
        continue_change(&mut self.conn, self.ws, change, 1)
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn chain_resumes_after_rollback_and_stops_at_mention() {
    isolated(|mut db| async move {
        let (id, root) = db.root().await;
        let mut previous = root.clone();
        let mut path = vec![];
        for i in 1..=5 {
            let next = external(&i.to_string());
            path.push(db.edge(&next, &previous).await);
            previous = next;
        }
        let mention = external("mention");
        link(
            &mut db.conn,
            db.ws,
            &mention,
            &previous,
            Relation::Mention,
            "reference",
            note().actor,
        )
        .await
        .unwrap();
        let child = external("child");
        db.edge(&child, &mention).await;
        let neighbor = external("neighbor");
        db.edge(&neighbor, &external("unrelated")).await;
        let change = db.remove(id).await;
        assert_eq!(db.edge(&external("1"), &root).await, path[0]);
        let direct = db.page(&external("1")).await;
        assert_eq!(direct.items[0].causes[0].change_id, change);
        assert!(!direct.complete);
        let before = db.page(&neighbor).await;
        assert!(!before.complete);
        assert_eq!(before.items[0].state, "review_required");
        assert!(before.items[0].causes.is_empty());
        let mut tx = db.conn.begin().await.unwrap();
        assert_eq!(
            continue_change(&mut tx, db.ws, change, 1)
                .await
                .unwrap()
                .processed,
            1
        );
        tx.rollback().await.unwrap();
        assert!(db.page(&external("2")).await.items[0].causes.is_empty());
        db.conn = PgConnection::connect(&db.url).await.unwrap();
        for i in 1..=5 {
            let step = db.step(change).await;
            assert_eq!(step.processed, 1);
            assert_eq!(step.complete, i == 5);
        }
        assert_eq!(db.step(change).await.processed, 0);
        let page = db.page(&previous).await;
        let cause = &page.items[0].causes[0];
        assert_eq!(cause.reason, "withdrawn");
        assert_eq!(
            cause.path.iter().map(|h| h.link_id).collect::<Vec<_>>(),
            path
        );
        assert_eq!(cause.path[0].project_id.as_deref(), Some("project-a"));
        assert_eq!(db.page(&mention).await.items[0].causes.len(), 1);
        for end in [child, neighbor] {
            let page = db.page(&end).await;
            assert!(page.complete);
            assert_eq!(page.items[0].state, "current");
            assert!(page.items[0].causes.is_empty());
        }
    })
    .await;
}

#[tokio::test]
async fn cycle_and_diamond_keep_both_paths() {
    isolated(|mut db| async move {
        let (id, root) = db.root().await;
        let (left, right, tip) = (external("left"), external("right"), external("tip"));
        let a = db.edge(&left, &root).await;
        let b = db.edge(&right, &root).await;
        let c = db.edge(&tip, &left).await;
        let d = db.edge(&tip, &right).await;
        db.edge(&left, &tip).await;
        db.edge(&root, &tip).await;
        let change = db.remove(id).await;
        for i in 1..=4 {
            let step = db.step(change).await;
            assert_eq!(step.processed, 1);
            assert_eq!(step.complete, i == 4);
        }
        let page = db.page(&tip).await;
        assert_eq!(page.items.len(), 2);
        for (item, (via, last)) in page.items.iter().zip([(a, c), (b, d)]) {
            assert_eq!(item.causes.len(), 1);
            let cause = &item.causes[0];
            assert_eq!(cause.via_link_id, Some(via));
            assert_eq!(
                cause.path.iter().map(|h| h.link_id).collect::<Vec<_>>(),
                [via, last]
            );
        }
        assert_eq!(db.page(&left).await.items.len(), 2);
        assert_eq!(
            db.page(&root).await.items[0].dependent_scope.as_deref(),
            Some("project")
        );
    })
    .await;
}

#[tokio::test]
async fn late_links_inherit_all_open_paths_and_stop_at_mentions() {
    isolated(|mut db| async move {
        let (d, e, f) = (external("d"), external("e"), external("f"));
        let mut sources = vec![];
        for _ in 0..2 {
            let (id, root) = db.root().await;
            let direct = db.edge(&d, &root).await;
            let change = db.remove(id).await;
            assert!(db.step(change).await.complete);
            sources.push((change, direct));
        }
        let leaf = db.edge(&f, &e).await;
        let late = db.edge(&e, &d).await;
        assert_eq!(db.edge(&e, &d).await, late);
        let page = db.page(&e).await;
        assert!(!page.complete);
        assert_eq!(page.items[0].causes.len(), 2);
        for (change, direct) in sources {
            let cause = page.items[0]
                .causes
                .iter()
                .find(|c| c.change_id == change)
                .unwrap();
            assert_eq!(cause.via_link_id, Some(direct));
            assert_eq!(
                cause.path.iter().map(|h| h.link_id).collect::<Vec<_>>(),
                [direct, late]
            );
            let step = db.step(change).await;
            assert_eq!(step.processed, 1);
            assert!(step.complete);
        }
        let page = db.page(&f).await;
        assert!(page.complete);
        assert_eq!(page.items[0].causes.len(), 2);
        for cause in &page.items[0].causes {
            assert_eq!(cause.path.len(), 3);
            assert_eq!(cause.path[2].link_id, leaf);
        }
        let mention = external("mention");
        db.edge(&external("before"), &mention).await;
        link(
            &mut db.conn,
            db.ws,
            &mention,
            &d,
            Relation::Mention,
            "ref",
            note().actor,
        )
        .await
        .unwrap();
        let page = db.page(&mention).await;
        assert!(page.complete);
        assert_eq!(page.items[0].causes.len(), 2);
        db.edge(&external("after"), &mention).await;
        for child in ["before", "after"] {
            assert_eq!(db.page(&external(child)).await.items[0].state, "current");
        }
    })
    .await;
}

#[tokio::test]
async fn late_cycle_revisits_done_node_without_reopening_closed_causes() {
    isolated(|mut db| async move {
        let (id, root) = db.root().await;
        let (d, e, old) = (external("d"), external("e"), external("old"));
        let direct = db.edge(&e, &root).await;
        let via = db.edge(&d, &e).await;
        let reviewed = db.edge(&old, &e).await;
        let (next, change) = insert(
            &mut db.conn,
            db.ws,
            NewKnowledge {
                supersedes: Some(id),
                ..note()
            },
        )
        .await
        .unwrap();
        let change = change.unwrap();
        assert!(!db.step(change).await.complete);
        assert!(db.step(change).await.complete);
        for (edge, basis) in [
            (direct, Endpoint::knowledge(id, next)),
            (reviewed, e.clone()),
        ] {
            confirm_link(&mut db.conn, db.ws, edge, &basis, &[change], note().actor)
                .await
                .unwrap();
        }
        let child = external("new");
        let leaf = db.edge(&child, &e).await;
        assert_eq!(db.page(&child).await.items[0].state, "current");
        let cycle = db.edge(&e, &d).await;
        assert!(!db.page(&child).await.complete);
        for i in 1..=3 {
            let step = db.step(change).await;
            assert_eq!(step.processed, 1);
            assert_eq!(step.complete, i == 3);
        }
        assert_eq!(db.page(&old).await.items[0].state, "current");
        let page = db.page(&child).await;
        let cause = &page.items[0].causes[0];
        assert_eq!(
            cause.path.iter().map(|h| h.link_id).collect::<Vec<_>>(),
            [direct, via, cycle, leaf]
        );
    })
    .await;
}

#[tokio::test]
async fn resumed_walk_reaches_dependents_added_after_review() {
    isolated(|mut db| async move {
        let (id, root) = db.root().await;
        let (d, e, b) = (external("d"), external("e"), external("b"));
        db.edge(&d, &root).await;
        let reviewed = db.edge(&b, &d).await;
        db.edge(&external("old"), &b).await;
        let change = db.remove(id).await;
        assert!(!db.step(change).await.complete);
        assert!(db.step(change).await.complete);
        confirm_link(&mut db.conn, db.ws, reviewed, &d, &[change], note().actor)
            .await
            .unwrap();
        let child = external("new");
        db.edge(&child, &b).await;
        let via = db.edge(&b, &e).await;
        assert_eq!(db.page(&child).await.items[0].state, "current");
        db.edge(&e, &d).await;
        let result = continue_change(&mut db.conn, db.ws, change, 3)
            .await
            .unwrap();
        assert!(result.complete);
        let page = db.page(&child).await;
        assert_eq!(page.items[0].state, "review_required");
        assert_eq!(page.items[0].causes[0].via_link_id, Some(via));
    })
    .await;
}

#[tokio::test]
async fn confirm_inherits_open_cause_from_new_version() {
    isolated(|mut db| async move {
        let (id, old) = db.root().await;
        let (d, e) = (external("d"), external("e"));
        let edge = db.edge(&d, &old).await;
        let (next, change) = insert(
            &mut db.conn,
            db.ws,
            NewKnowledge {
                supersedes: Some(id),
                ..note()
            },
        )
        .await
        .unwrap();
        let change = change.unwrap();
        let current = Endpoint::knowledge(id, next);
        let (source, root) = db.root().await;
        let via = db.edge(&current, &root).await;
        let open = db.remove(source).await;
        db.edge(&e, &d).await;
        assert!(matches!(
            link(&mut db.conn, db.ws, &d, &current, Relation::Basis, "retry", note().actor).await,
            Err(Error::Conflict(State::ConfirmExistingLink(existing))) if existing == edge
        ));
        assert_eq!(db.edge(&d, &old).await, edge);
        confirm_link(&mut db.conn, db.ws, edge, &current, &[change], note().actor)
            .await
            .unwrap();
        assert_eq!(db.edge(&d, &current).await, edge);
        let page = db.page(&d).await;
        assert!(!page.complete);
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].causes.len(), 1);
        let cause = &page.items[0].causes[0];
        assert_eq!(cause.change_id, open);
        assert_eq!(cause.via_link_id, Some(via));
        assert_eq!(cause.path[1].basis, current);
        assert!(db.step(open).await.complete);
        let child = db.page(&e).await;
        let causes = &child.items[0].causes;
        assert_eq!(causes.len(), 2);
        assert!(causes.iter().any(|c| c.change_id == change));
        assert!(causes.iter().any(|c| c.change_id == open));
    })
    .await;
}

#[tokio::test]
async fn outer_transaction_blocks_only_writers_in_its_workspace() {
    isolated(|mut db| async move {
        let mut other = PgConnection::connect(&db.url).await.unwrap();
        sqlx::query("SET lock_timeout = '250ms'").execute(&mut other).await.unwrap();
        let mut tx = db.conn.begin().await.unwrap();
        let (d, b) = (external("d"), external("b"));
        link(&mut tx, db.ws, &d, &b, Relation::Basis, "test", note().actor).await.unwrap();
        assert!(links(&mut other, db.ws, &d, None, 1).await.unwrap().items.is_empty());
        expire(&mut other, Uuid::now_v7(), note().now, 1).await.unwrap();
        assert!(matches!(
            expire(&mut other, db.ws, note().now, 1).await,
            Err(Error::Storage(sqlx::Error::Database(err))) if err.code().as_deref() == Some("55P03")
        ));
        tx.commit().await.unwrap();
        assert!(matches!(
            continue_change(&mut db.conn, db.ws, Uuid::now_v7(), 1).await,
            Err(Error::NotFound)
        ));
        // A failed writer must release the lock without another round trip on db.conn.
        expire(&mut other, db.ws, note().now, 1).await.unwrap();
    }).await;
}

#[tokio::test]
async fn concurrent_link_walk_and_replacement_keep_all_causes() {
    isolated(|mut db| async move {
        let mut worker = PgConnection::connect(&db.url).await.unwrap();
        let mut writer = PgConnection::connect(&db.url).await.unwrap();
        let mut registrar = PgConnection::connect(&db.url).await.unwrap();
        for conn in [&mut db.conn, &mut worker, &mut writer, &mut registrar] {
            sqlx::query("SET lock_timeout = '3s'")
                .execute(conn)
                .await
                .unwrap();
        }
        for i in 0..8 {
            let (a, root) = db.root().await;
            let (id, d) = db.root().await;
            let (_, e) = db.root().await;
            let f = external(&format!("f-{i}"));
            let g = external(&format!("g-{i}"));
            db.edge(&d, &root).await;
            db.edge(&e, &d).await;
            let first = db.remove(a).await;
            let (linked, walked, replaced, direct) = tokio::join!(
                link(
                    &mut db.conn,
                    db.ws,
                    &f,
                    &e,
                    Relation::Basis,
                    "late",
                    note().actor
                ),
                continue_change(&mut worker, db.ws, first, 1),
                insert(
                    &mut writer,
                    db.ws,
                    NewKnowledge {
                        supersedes: Some(id),
                        ..note()
                    }
                ),
                link(
                    &mut registrar,
                    db.ws,
                    &g,
                    &d,
                    Relation::Basis,
                    "direct",
                    note().actor
                )
            );
            let edge = linked.unwrap();
            assert_eq!(walked.unwrap().processed, 1);
            let second = replaced.unwrap().1.unwrap();
            for change in [first, second] {
                assert!(
                    continue_change(&mut worker, db.ws, change, 3)
                        .await
                        .unwrap()
                        .complete
                );
            }
            let page = db.page(&g).await;
            match direct {
                Ok(_) => assert!(page.items[0].causes.iter().any(|c| c.change_id == second)),
                Err(Error::Conflict(State::Inactive)) => assert!(page.items.is_empty()),
                Err(err) => panic!("unexpected registration failure: {err}"),
            }
            let page = db.page(&f).await;
            assert!(page.complete);
            assert_eq!(page.items[0].link_id, edge);
            let causes = &page.items[0].causes;
            assert_eq!(causes.len(), 2);
            assert!(causes
                .iter()
                .any(|c| c.change_id == first && c.path.len() == 3));
            assert!(causes
                .iter()
                .any(|c| c.change_id == second && c.path.len() == 2));
        }
    })
    .await;
}

#[tokio::test]
async fn direct_fanout_is_atomic_and_workers_share_cursor() {
    isolated(|mut db| async move {
        let (id, root) = db.root().await;
        let hub = external("0");
        for i in 0..250 {
            db.edge(&external(&i.to_string()), &root).await;
        }
        for i in 0..23 {
            db.edge(&external(&format!("leaf-{i}")), &hub).await;
        }
        let mut tx = db.conn.begin().await.unwrap();
        let (_, change) = insert(
            &mut tx,
            db.ws,
            NewKnowledge {
                supersedes: Some(id),
                ..note()
            },
        )
        .await
        .unwrap();
        let count = "SELECT count(*) FROM knowledge_link_causes WHERE change_id=$1";
        assert_eq!(
            sqlx::query_scalar::<_, i64>(count)
                .bind(change)
                .fetch_one(&mut *tx)
                .await
                .unwrap(),
            250
        );
        tx.rollback().await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM knowledge_changes")
                .fetch_one(&mut db.conn)
                .await
                .unwrap(),
            0
        );
        let change = db.remove(id).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>(count)
                .bind(change)
                .fetch_one(&mut db.conn)
                .await
                .unwrap(),
            250
        );
        let mut other = PgConnection::connect(&db.url).await.unwrap();
        let mut total = 0;
        for _ in 0..4 {
            let (a, b) = tokio::join!(
                continue_change(&mut db.conn, db.ws, change, 3),
                continue_change(&mut other, db.ws, change, 3)
            );
            for result in [a.unwrap(), b.unwrap()] {
                assert!(result.processed <= 3);
                total += result.processed;
            }
        }
        assert_eq!(total, 23);
        assert!(db.step(change).await.complete);
        assert_eq!(
            sqlx::query_scalar::<_, i64>(count)
                .bind(change)
                .fetch_one(&mut db.conn)
                .await
                .unwrap(),
            273
        );
    })
    .await;
}

#[tokio::test]
async fn validity_filters_precede_expiry_and_manifest_changes() {
    isolated(|mut db| async move {
        let mut tx = db.conn.begin().await.unwrap();
        // PostgreSQL fixes now() at transaction start. Cross the boundary without editing a revision.
        let until: chrono::NaiveDateTime =
            sqlx::query_scalar("SELECT (now() AT TIME ZONE 'UTC') + interval '1 microsecond'")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let future = until + chrono::Duration::days(1);
        let mut ids = vec![];
        for plan_id in [None, Some("plan")] {
            for (valid_from, valid_until) in [(None, Some(until)), (Some(future), None)] {
                let (id, _) = insert(
                    &mut tx,
                    db.ws,
                    NewKnowledge {
                        valid_from,
                        valid_until,
                        plan_id,
                        ..note()
                    },
                )
                .await
                .unwrap();
                ids.push(id);
            }
        }
        let id = ids[0];
        let root = Endpoint::knowledge(id, id);
        let child = external("child");
        let edge = link(
            &mut tx,
            db.ws,
            &child,
            &root,
            Relation::Basis,
            "test",
            note().actor,
        )
        .await
        .unwrap();
        let manifest = runtime_manifest(&mut tx, db.ws, PROJECT).await.unwrap();
        assert_eq!(manifest.len(), 1);
        assert_eq!(manifest[0].id, id);
        tx.commit().await.unwrap();
        let kinds = ["decision".into()];
        assert!(read(&mut db.conn, db.ws, PROJECT, &kinds, Some("plan"))
            .await
            .unwrap()
            .is_empty());
        assert!(
            read_plan(&mut db.conn, db.ws, PROJECT, &kinds, "plan", None)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(runtime_manifest(&mut db.conn, db.ws, PROJECT)
            .await
            .unwrap()
            .is_empty());
        assert!(runtime_page(&mut db.conn, db.ws, PROJECT, &ids)
            .await
            .unwrap()
            .is_empty());
        let before = db.page(&child).await;
        assert!(!before.complete);
        assert_eq!(before.items[0].state, "review_required");
        let mut other = PgConnection::connect(&db.url).await.unwrap();
        let (a, b) = tokio::join!(
            expire(&mut db.conn, db.ws, until, 1),
            expire(&mut other, db.ws, until, 1)
        );
        let mut changes = a.unwrap();
        changes.extend(b.unwrap());
        changes.extend(expire(&mut db.conn, db.ws, until, 1).await.unwrap());
        assert_eq!(changes.len(), 2);
        assert!(expire(&mut db.conn, db.ws, until, 1)
            .await
            .unwrap()
            .is_empty());
        let page = db.page(&child).await;
        assert!(page.complete);
        let cause = &page.items[0].causes[0];
        assert_eq!(cause.kind, "expired");
        assert!(changes.contains(&cause.change_id));
        assert!(matches!(
            confirm_link(
                &mut db.conn,
                db.ws,
                edge,
                &root,
                &[cause.change_id],
                note().actor
            )
            .await,
            Err(Error::Conflict(State::Inactive))
        ));
        assert!(history(&mut db.conn, db.ws, id).await.unwrap()[0]
            .retired_at
            .is_none());
    })
    .await;
}

#[tokio::test]
async fn confirmation_is_selective_and_preserves_paths_and_scope() {
    isolated(|mut db| async move {
        let (id, root) = db.root().await;
        let (other, second) = db.root().await;
        let middle = external("middle");
        let tip = external("tip");
        let direct = db.edge(&middle, &root).await;
        db.edge(&middle, &second).await;
        let target = db.edge(&tip, &middle).await;
        let (successor, change) = insert(
            &mut db.conn,
            db.ws,
            NewKnowledge {
                supersedes: Some(id),
                scope: Scope::Project("project-b"),
                change_reason: Some("new"),
                ..note()
            },
        )
        .await
        .unwrap();
        let first = change.unwrap();
        let last = db.remove(other).await;
        assert!(db.step(first).await.complete);
        assert!(db.step(last).await.complete);
        assert_eq!(db.edge(&tip, &middle).await, target);
        assert!(matches!(
            confirm_link(&mut db.conn, db.ws, direct, &root, &[first], note().actor).await,
            Err(Error::Conflict(State::Inactive))
        ));
        let current = Endpoint::knowledge(id, successor);
        let actor = note().actor;
        confirm_link(&mut db.conn, db.ws, direct, &current, &[first], actor)
            .await
            .unwrap();
        let page = db.page(&middle).await;
        assert_eq!(page.items[0].checked_by, actor);
        assert_eq!(page.items[0].basis, current);
        assert_eq!(page.items[0].basis_project_id.as_deref(), Some("project-b"));
        assert_eq!(page.items[0].state, "current");
        let first_page = links(&mut db.conn, db.ws, &tip, None, 1).await.unwrap();
        assert!(first_page.next_cursor.is_some());
        let cause = &first_page.items[0].causes[0];
        assert_eq!(cause.change_id, first);
        assert_eq!(cause.path[0].basis, root);
        assert_eq!(cause.path[0].project_id.as_deref(), Some("project-a"));
        assert_eq!(cause.successor_project_id.as_deref(), Some("project-b"));
        let next = links(&mut db.conn, db.ws, &tip, first_page.next_cursor, 1)
            .await
            .unwrap();
        assert_eq!(next.items[0].causes[0].change_id, last);
        assert!(next.next_cursor.is_none());
        assert!(confirm_link(
            &mut db.conn,
            db.ws,
            target,
            &middle,
            &[first, Uuid::now_v7()],
            actor
        )
        .await
        .is_err());
        assert_eq!(db.page(&tip).await.items[0].causes.len(), 2);
        let revised = Endpoint {
            version: "revision-2".into(),
            ..middle
        };
        confirm_link(&mut db.conn, db.ws, target, &revised, &[first], actor)
            .await
            .unwrap();
        let page = db.page(&tip).await;
        assert_eq!(page.items[0].state, "review_required");
        assert_eq!(page.items[0].causes.len(), 1);
        assert_eq!(page.items[0].causes[0].change_id, last);
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM knowledge_link_causes
            WHERE link_id=$1 AND closed_by=$2 AND confirmed_basis=$3"
            )
            .bind(target)
            .bind(actor)
            .bind(revised)
            .fetch_one(&mut db.conn)
            .await
            .unwrap(),
            1
        );
    })
    .await;
}

#[tokio::test]
async fn graph_is_scoped_to_workspace_and_exact_version() {
    isolated(|mut db| async move {
        let (id, root) = db.root().await;
        let foreign = Uuid::now_v7();
        let dep = external("dep");
        for (d, b) in [(&root, &dep), (&dep, &root)] {
            assert!(matches!(
                link(
                    &mut db.conn,
                    foreign,
                    d,
                    b,
                    Relation::Basis,
                    "test",
                    note().actor
                )
                .await,
                Err(Error::NotFound)
            ));
        }
        let wrong = Endpoint::knowledge(Uuid::now_v7(), id);
        assert!(link(
            &mut db.conn,
            db.ws,
            &dep,
            &wrong,
            Relation::Basis,
            "test",
            note().actor
        )
        .await
        .is_err());
        db.edge(&dep, &root).await;
        let tip = external("tip");
        let edge = db.edge(&tip, &dep).await;
        let change = db.remove(id).await;
        let empty = links(&mut db.conn, foreign, &dep, None, 10).await.unwrap();
        assert!(empty.items.is_empty() && empty.complete);
        assert!(matches!(
            continue_change(&mut db.conn, foreign, change, 10).await,
            Err(Error::NotFound)
        ));
        assert!(db.step(change).await.complete);
        assert!(matches!(
            confirm_link(&mut db.conn, foreign, edge, &dep, &[change], note().actor).await,
            Err(Error::NotFound)
        ));
        assert_eq!(db.page(&tip).await.items[0].causes.len(), 1);
    })
    .await;
}

#[tokio::test]
async fn stdio_link_budget_resumes_inside_one_link() {
    isolated(|mut db| async move {
        let middle = external("middle");
        let tip = external("tip");
        db.edge(&tip, &middle).await;
        let mut changes = vec![];
        for _ in 0..3 {
            let (id, root) = db.root().await;
            db.edge(&middle, &root).await;
            let change = db.remove(id).await;
            changes.push(change);
            assert!(db.step(change).await.complete);
        }
        let mut s = Session::start(Some(&db));
        let one = s.call("kioku_links", json!({"dependent":tip,"limit":1}));
        let budget = one.to_string().len();
        let mut args = json!({"dependent":tip,"budget":budget});
        for (i, change) in changes.iter().enumerate() {
            let result = s.call("kioku_links", args.clone());
            assert!(result.to_string().len() <= budget);
            assert_eq!(result["items"][0]["causes"].as_array().unwrap().len(), 1);
            assert_eq!(result["items"][0]["causes"][0]["change_id"], json!(change));
            assert_eq!(result["truncated"], i < 2);
            args["after"] = result["next_cursor"].clone();
        }
        s.finish();
    })
    .await;
}

#[tokio::test]
async fn stdio_recheck_and_confirm() {
    isolated(|db| async move {
        let mut s = Session::start(Some(&db));
        let mut write =
            json!({"scope":"workspace","kind":"decision","title":"test","summary":"test"});
        let first = s.call("kioku_write", write.clone());
        let id = first["knowledge_id"].clone();
        let mut basis = json!({"owner":"kioku","kind":"knowledge","id":id,"version":id});
        let dep = external("dep");
        let edge = s.call(
            "kioku_link",
            json!({"dependent":dep,"basis":basis,"relation":"basis","reason":"test"}),
        );
        s.call(
            "kioku_link",
            json!({"dependent":external("tip"),"basis":dep,"relation":"basis","reason":"test"}),
        );
        write["supersedes"] = id;
        let new = s.call("kioku_write", write);
        let change = &new["change_id"];
        assert!(change.is_string());
        let small = s.call("kioku_links", json!({"dependent":dep,"budget":256}));
        assert!(small.to_string().len() <= 256);
        assert_eq!(small["truncated"], true);
        let page = s.call("kioku_links", json!({"dependent":dep}));
        assert_eq!(page["complete"], false);
        assert_eq!(&page["items"][0]["causes"][0]["change_id"], change);
        let progress = s.call("kioku_recheck", json!({"limit":1}));
        assert_eq!(&progress["change_id"], change);
        assert_eq!(progress["processed"], 1);
        assert_eq!(progress["complete"], true);
        basis["version"] = new["knowledge_id"].clone();
        let conflict = s.request(
            "tools/call",
            json!({"name":"kioku_link","arguments":{
                "dependent":dep,"basis":basis,"relation":"basis","reason":"retry"
            }}),
        );
        assert_eq!(conflict["result"]["isError"], true);
        let error: Value =
            serde_json::from_str(conflict["result"]["content"][0]["text"].as_str().unwrap())
                .unwrap();
        assert_eq!(error["link_id"], edge["link_id"]);
        assert!(error["error"]
            .as_str()
            .unwrap()
            .contains("kioku_confirm_link"));
        s.call(
            "kioku_confirm_link",
            json!({"link_id":edge["link_id"],"basis":basis,"change_ids":[change]}),
        );
        assert_eq!(
            s.call("kioku_links", json!({"dependent":dep}))["items"][0]["state"],
            "current"
        );
        let retired = s.call(
            "kioku_retire",
            json!({"id":new["knowledge_id"],"reason":"test"}),
        );
        assert!(retired["change_id"].is_string());
        s.call(
            "kioku_write",
            json!({"scope":"workspace","kind":"decision","title":"test","summary":"test",
            "valid_until":"2020-01-01T00:00:00Z"}),
        );
        let result = s.call("kioku_recheck", json!({"change_id":retired["change_id"]}));
        assert_eq!(result["expired"].as_array().unwrap().len(), 1);
        s.finish();
    })
    .await;
}
