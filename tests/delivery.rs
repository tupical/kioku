use chrono::{Duration, NaiveDateTime, Utc};
use kioku::{
    ack_delivery, confirm_link, continue_change, expire, insert, link, nack_delivery, prune_events,
    pull_events, reconcile_snapshot, retire, subscribe, subscription, unsubscribe, Endpoint, Error,
    EventKind, Maturity, NewKnowledge, Relation, Scope,
};
use sqlx::{Connection, PgConnection};
use std::future::Future;
use std::process::Command;
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_kioku");
const PROJECT_A: Scope = Scope::Project("project-a");
const PROJECT_B: Scope = Scope::Project("project-b");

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

fn note(scope: Scope<'static>, now: NaiveDateTime) -> NewKnowledge<'static> {
    NewKnowledge {
        id: None,
        actor: Uuid::now_v7(),
        kind: "decision",
        title: "Решение",
        summary: "Краткое описание",
        body: "Подробности",
        scope,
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
        now,
    }
}

fn external(id: &str, version: &str) -> Endpoint {
    Endpoint {
        owner: "bunko".into(),
        kind: "observation".into(),
        id: id.into(),
        version: version.into(),
    }
}

#[tokio::test]
async fn outbox_emits_commit_ordered_events_across_all_cause_mutations_and_rolls_back_atomically() {
    isolated(|Db { mut conn, ws, .. }| async move {
        let now = Utc::now().naive_utc();
        let actor = Uuid::now_v7();
        let subscriber = Uuid::now_v7();

        let (root_v1, _) = insert(&mut conn, ws, note(PROJECT_A, now)).await.unwrap();
        let (mid_v1, _) = insert(&mut conn, ws, note(PROJECT_B, now)).await.unwrap();
        let root_ep_v1 = Endpoint::knowledge(root_v1, root_v1);
        let mid_ep_v1 = Endpoint::knowledge(mid_v1, mid_v1);
        let leaf_ep = external("obs-1", "v1");

        let link_mid = link(
            &mut conn,
            ws,
            &mid_ep_v1,
            &root_ep_v1,
            Relation::Basis,
            "mid depends on root",
            actor,
        )
        .await
        .unwrap();
        let link_leaf = link(
            &mut conn,
            ws,
            &leaf_ep,
            &mid_ep_v1,
            Relation::Basis,
            "leaf depends on mid",
            actor,
        )
        .await
        .unwrap();

        let sub_mid = subscribe(&mut conn, ws, link_mid, subscriber, "runtime-mid", now)
            .await
            .unwrap();
        let sub_leaf = subscribe(&mut conn, ws, link_leaf, subscriber, "runtime-leaf", now)
            .await
            .unwrap();
        assert_eq!(sub_mid.acked_seq, 0);
        assert!(!sub_mid.reconcile_required);
        assert_eq!(sub_leaf.acked_seq, 0);
        assert!(!sub_leaf.reconcile_required);

        // Rolled-back outer transaction must leave zero outbox events.
        {
            let mut tx = conn.begin().await.unwrap();
            let (_, change) = insert(
                &mut tx,
                ws,
                NewKnowledge {
                    supersedes: Some(root_v1),
                    change_reason: Some("aborted replacement"),
                    ..note(PROJECT_A, now)
                },
            )
            .await
            .unwrap();
            assert!(change.is_some());
            let inside: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM knowledge_change_events WHERE workspace_id = $1",
            )
            .bind(ws)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
            assert_eq!(inside, 1);
            tx.rollback().await.unwrap();
        }
        let after_rollback: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM knowledge_change_events WHERE workspace_id = $1",
        )
        .bind(ws)
        .fetch_one(&mut conn)
        .await
        .unwrap();
        assert_eq!(after_rollback, 0);

        // 1) Replace root_v1 -> root_v2: marks link_mid immediately, queues walk to mid_v1.
        let (root_v2, Some(change_root)) = insert(
            &mut conn,
            ws,
            NewKnowledge {
                supersedes: Some(root_v1),
                change_reason: Some("refresh root"),
                ..note(PROJECT_A, now)
            },
        )
        .await
        .unwrap() else {
            panic!("expected replacement change");
        };

        let mid_page = pull_events(
            &mut conn,
            ws,
            sub_mid.subscription_id,
            subscriber,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert!(!mid_page.gap);
        assert!(
            !mid_page.complete,
            "walk to leaf is still pending before continue_change"
        );
        assert_eq!(mid_page.items.len(), 1);
        let ev_mid = &mid_page.items[0];
        assert_eq!(ev_mid.event_id.get_version_num(), 7);
        assert_eq!(ev_mid.event_kind, EventKind::CauseOpened);
        assert_eq!(ev_mid.change_id, change_root);
        assert_eq!(ev_mid.change_kind, "replaced");
        assert_eq!(ev_mid.change_reason, "refresh root");
        assert_eq!(ev_mid.previous_id, root_v1);
        assert_eq!(ev_mid.successor_id, Some(root_v2));
        assert_eq!(ev_mid.dependent_project_id.as_deref(), Some("project-b"));
        assert_eq!(ev_mid.basis_project_id.as_deref(), Some("project-a"));
        assert_eq!(ev_mid.successor_project_id.as_deref(), Some("project-a"));
        assert_eq!(ev_mid.path.len(), 1);
        assert_eq!(ev_mid.path[0].link_id, link_mid);
        assert!(!ev_mid.redelivered);

        // 2) Advance transitive walk -> emits cause_opened on link_leaf with 2-hop path.
        let progress = continue_change(&mut conn, ws, change_root, 10)
            .await
            .unwrap();
        assert!(progress.complete);

        let leaf_page = pull_events(
            &mut conn,
            ws,
            sub_leaf.subscription_id,
            subscriber,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert!(leaf_page.complete);
        assert_eq!(leaf_page.items.len(), 1);
        let ev_leaf = &leaf_page.items[0];
        assert!(ev_leaf.seq > ev_mid.seq);
        assert_eq!(ev_leaf.event_id.get_version_num(), 7);
        assert_eq!(ev_leaf.event_kind, EventKind::CauseOpened);
        assert_eq!(ev_leaf.via_link_id, Some(link_mid));
        assert_eq!(ev_leaf.path.len(), 2);
        assert_eq!(ev_leaf.path[0].link_id, link_mid);
        assert_eq!(ev_leaf.path[0].project_id.as_deref(), Some("project-a"));
        assert_eq!(ev_leaf.path[1].link_id, link_leaf);
        assert_eq!(ev_leaf.path[1].project_id.as_deref(), Some("project-b"));

        ack_delivery(
            &mut conn,
            ws,
            sub_leaf.subscription_id,
            subscriber,
            ev_leaf.seq,
            false,
            now,
        )
        .await
        .unwrap();

        // 3) Late link inheriting open cause emits cause_opened atomically in link() tx.
        let late_ep = external("obs-late", "v1");
        let link_late = link(
            &mut conn,
            ws,
            &late_ep,
            &mid_ep_v1,
            Relation::Basis,
            "late link",
            actor,
        )
        .await
        .unwrap();
        let late_events: Vec<(String, Uuid)> = sqlx::query_as(
            "SELECT event_kind, change_id FROM knowledge_change_events
             WHERE workspace_id = $1 AND link_id = $2",
        )
        .bind(ws)
        .bind(link_late)
        .fetch_all(&mut conn)
        .await
        .unwrap();
        assert_eq!(late_events, vec![("cause_opened".into(), change_root)]);

        // 4) confirm_link moving to a basis version with its own open cause emits
        //    cause_closed followed strictly by cause_opened in seq order.
        let (other_root, _) = insert(&mut conn, ws, note(PROJECT_A, now)).await.unwrap();
        let other_root_ep = Endpoint::knowledge(other_root, other_root);
        let (mid_v2, Some(change_mid)) = insert(
            &mut conn,
            ws,
            NewKnowledge {
                supersedes: Some(mid_v1),
                change_reason: Some("upgrade mid"),
                ..note(PROJECT_B, now)
            },
        )
        .await
        .unwrap() else {
            panic!("expected mid replacement");
        };
        let mid_ep_v2 = Endpoint::knowledge(mid_v1, mid_v2);
        link(
            &mut conn,
            ws,
            &mid_ep_v2,
            &other_root_ep,
            Relation::Basis,
            "mid v2 depends on other root",
            actor,
        )
        .await
        .unwrap();
        let (_, _, change_retired) =
            retire(&mut conn, ws, other_root, actor, Some("retire other"), now)
                .await
                .unwrap();
        // Advance walk if any pending changes exist.
        while let Some(pending_id) = kioku::pending(&mut conn, ws).await.unwrap() {
            continue_change(&mut conn, ws, pending_id, 100)
                .await
                .unwrap();
        }

        // Pull and ack the mid replacement event on sub_leaf first.
        let mid_change_page = pull_events(
            &mut conn,
            ws,
            sub_leaf.subscription_id,
            subscriber,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert_eq!(mid_change_page.items.len(), 1);
        assert_eq!(mid_change_page.items[0].change_id, change_mid);
        ack_delivery(
            &mut conn,
            ws,
            sub_leaf.subscription_id,
            subscriber,
            mid_change_page.items[0].seq,
            false,
            now,
        )
        .await
        .unwrap();

        // Confirm both open causes (change_root, change_mid) on link_leaf while switching basis to mid_v2,
        // which itself has an open cause `change_retired`.
        confirm_link(
            &mut conn,
            ws,
            link_leaf,
            &mid_ep_v2,
            &[change_root, change_mid],
            actor,
        )
        .await
        .unwrap();

        let confirm_page = pull_events(
            &mut conn,
            ws,
            sub_leaf.subscription_id,
            subscriber,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert_eq!(confirm_page.items.len(), 3);
        assert_eq!(confirm_page.items[0].event_kind, EventKind::CauseClosed);
        assert_eq!(confirm_page.items[1].event_kind, EventKind::CauseClosed);
        assert_eq!(confirm_page.items[2].event_kind, EventKind::CauseOpened);
        assert!(confirm_page.items[0].seq < confirm_page.items[1].seq);
        assert!(confirm_page.items[1].seq < confirm_page.items[2].seq);
        assert_eq!(
            confirm_page.items[0].confirmed_basis.as_ref(),
            Some(&mid_ep_v2)
        );
        assert_eq!(confirm_page.items[0].closed_by, Some(actor));
        assert!(confirm_page.items[0].closed_at.is_some());
        assert_eq!(confirm_page.items[2].change_id, change_retired);
        assert_eq!(confirm_page.items[2].change_kind, "retired");

        // 5) expire() also emits cause_opened atomically.
        let valid_from = now - Duration::hours(2);
        let valid_until = now - Duration::hours(1);
        let (expiring, _) = insert(
            &mut conn,
            ws,
            NewKnowledge {
                valid_from: Some(valid_from),
                valid_until: Some(now + Duration::hours(1)),
                ..note(PROJECT_A, now)
            },
        )
        .await
        .unwrap();
        let exp_link = link(
            &mut conn,
            ws,
            &external("exp-obs", "v1"),
            &Endpoint::knowledge(expiring, expiring),
            Relation::Mention,
            "mention expiring note",
            actor,
        )
        .await
        .unwrap();
        let sub_exp = subscribe(&mut conn, ws, exp_link, subscriber, "exp-consumer", now)
            .await
            .unwrap();
        // Force valid_until into the past to trigger expire().
        sqlx::query(
            "UPDATE workspace_live_knowledge SET valid_until = $3
             WHERE workspace_id = $1 AND knowledge_id = $2",
        )
        .bind(ws)
        .bind(expiring)
        .bind(valid_until)
        .execute(&mut conn)
        .await
        .unwrap();

        let expired_changes = expire(&mut conn, ws, now, 10).await.unwrap();
        assert_eq!(expired_changes.len(), 1);
        let exp_page = pull_events(
            &mut conn,
            ws,
            sub_exp.subscription_id,
            subscriber,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert_eq!(exp_page.items.len(), 1);
        assert_eq!(exp_page.items[0].event_kind, EventKind::CauseOpened);
        assert_eq!(exp_page.items[0].change_kind, "expired");
        assert_eq!(exp_page.items[0].change_id, expired_changes[0]);
    })
    .await;
}

#[tokio::test]
async fn subscription_lifecycle_validation_idempotency_and_isolation() {
    isolated(|Db { mut conn, ws, .. }| async move {
        let now = Utc::now().naive_utc();
        let actor = Uuid::now_v7();
        let sub_a = Uuid::now_v7();
        let sub_b = Uuid::now_v7();
        let other_ws = Uuid::now_v7();

        // Missing link -> NotFound.
        assert!(matches!(
            subscribe(&mut conn, ws, Uuid::now_v7(), sub_a, "consumer", now).await,
            Err(Error::NotFound)
        ));

        let (k1, _) = insert(&mut conn, ws, note(PROJECT_A, now)).await.unwrap();
        let edge = link(
            &mut conn,
            ws,
            &external("doc", "v1"),
            &Endpoint::knowledge(k1, k1),
            Relation::Basis,
            "basis",
            actor,
        )
        .await
        .unwrap();

        // Consumer validation.
        let too_long = "c".repeat(161);
        for bad in [
            "",
            "   ",
            "bad\nconsumer",
            "bad\0consumer",
            too_long.as_str(),
        ] {
            assert!(
                matches!(
                    subscribe(&mut conn, ws, edge, sub_a, bad, now).await,
                    Err(Error::Invalid("invalid consumer"))
                ),
                "expected invalid consumer for {bad:?}"
            );
        }

        // Idempotent subscribe (including trimmed whitespace) returns same subscription_id.
        let first = subscribe(&mut conn, ws, edge, sub_a, "  runtime-1  ", now)
            .await
            .unwrap();
        assert_eq!(first.consumer, "runtime-1");
        assert!(!first.reconcile_required);
        let retry = subscribe(&mut conn, ws, edge, sub_a, "runtime-1", now)
            .await
            .unwrap();
        assert_eq!(retry.subscription_id, first.subscription_id);

        // Distinct consumer or distinct subscriber gets a distinct subscription_id.
        let second_consumer = subscribe(&mut conn, ws, edge, sub_a, "runtime-2", now)
            .await
            .unwrap();
        assert_ne!(second_consumer.subscription_id, first.subscription_id);
        let other_owner = subscribe(&mut conn, ws, edge, sub_b, "runtime-1", now)
            .await
            .unwrap();
        assert_ne!(other_owner.subscription_id, first.subscription_id);

        // Subscriber / workspace isolation.
        assert!(matches!(
            subscription(&mut conn, ws, first.subscription_id, sub_b).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            subscription(&mut conn, other_ws, first.subscription_id, sub_a).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            pull_events(&mut conn, ws, first.subscription_id, sub_b, None, 10, now).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            ack_delivery(&mut conn, ws, first.subscription_id, sub_b, 0, false, now).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            nack_delivery(&mut conn, ws, first.subscription_id, sub_b, "err", now).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            reconcile_snapshot(&mut conn, ws, first.subscription_id, sub_b).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            unsubscribe(&mut conn, ws, first.subscription_id, sub_b, now).await,
            Err(Error::NotFound)
        ));

        // Unsubscribe revokes access and allows fresh re-subscribe.
        unsubscribe(&mut conn, ws, first.subscription_id, sub_a, now)
            .await
            .unwrap();
        assert!(matches!(
            unsubscribe(&mut conn, ws, first.subscription_id, sub_a, now).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            subscription(&mut conn, ws, first.subscription_id, sub_a).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            pull_events(&mut conn, ws, first.subscription_id, sub_a, None, 10, now).await,
            Err(Error::NotFound)
        ));

        let resub = subscribe(&mut conn, ws, edge, sub_a, "runtime-1", now)
            .await
            .unwrap();
        assert_ne!(resub.subscription_id, first.subscription_id);

        // Subscribing to a link that ALREADY has an open cause forces reconcile_required = true.
        retire(&mut conn, ws, k1, actor, Some("obsolete"), now)
            .await
            .unwrap();
        let late_sub = subscribe(&mut conn, ws, edge, sub_a, "late-consumer", now)
            .await
            .unwrap();
        assert_eq!(late_sub.acked_seq, 0);
        assert_eq!(late_sub.delivered_seq, 0);
        assert!(late_sub.reconcile_required);
        let late_pull = pull_events(
            &mut conn,
            ws,
            late_sub.subscription_id,
            sub_a,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert!(late_pull.gap);
        assert!(late_pull.reconcile_required);
        assert!(late_pull.items.is_empty());
    })
    .await;
}

#[tokio::test]
async fn pull_pagination_redelivery_stability_and_monotonic_idempotent_ack() {
    isolated(|Db { mut conn, ws, .. }| async move {
        let now = Utc::now().naive_utc();
        let actor = Uuid::now_v7();
        let subscriber = Uuid::now_v7();

        let (v1, _) = insert(&mut conn, ws, note(PROJECT_A, now)).await.unwrap();
        let edge = link(
            &mut conn,
            ws,
            &external("client", "v1"),
            &Endpoint::knowledge(v1, v1),
            Relation::Basis,
            "basis",
            actor,
        )
        .await
        .unwrap();
        let sub = subscribe(&mut conn, ws, edge, subscriber, "worker", now)
            .await
            .unwrap();

        // Emit 3 events on `edge`: replace (opened), confirm (closed), retire (opened).
        let (v2, Some(c1)) = insert(
            &mut conn,
            ws,
            NewKnowledge {
                supersedes: Some(v1),
                ..note(PROJECT_A, now)
            },
        )
        .await
        .unwrap() else {
            panic!("expected change");
        };
        confirm_link(
            &mut conn,
            ws,
            edge,
            &Endpoint::knowledge(v1, v2),
            &[c1],
            actor,
        )
        .await
        .unwrap();
        let (_, _, c2) = retire(&mut conn, ws, v2, actor, Some("sunset"), now)
            .await
            .unwrap();

        // Parameter validation.
        assert!(matches!(
            pull_events(&mut conn, ws, sub.subscription_id, subscriber, None, 0, now).await,
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            pull_events(
                &mut conn,
                ws,
                sub.subscription_id,
                subscriber,
                None,
                101,
                now
            )
            .await,
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            pull_events(
                &mut conn,
                ws,
                sub.subscription_id,
                subscriber,
                Some(-1),
                10,
                now
            )
            .await,
            Err(Error::Invalid(_))
        ));

        // Paginate 2 + 1.
        let p1 = pull_events(&mut conn, ws, sub.subscription_id, subscriber, None, 2, now)
            .await
            .unwrap();
        assert!(!p1.gap);
        assert!(p1.has_more);
        assert_eq!(p1.items.len(), 2);
        assert!(!p1.items[0].redelivered);
        assert!(!p1.items[1].redelivered);
        assert_eq!(p1.items[0].event_kind, EventKind::CauseOpened);
        assert_eq!(p1.items[0].change_id, c1);
        assert_eq!(p1.items[1].event_kind, EventKind::CauseClosed);
        assert_eq!(p1.items[1].change_id, c1);
        assert!(p1.items[0].seq < p1.items[1].seq);
        let tok1 = p1.delivery_token.expect("token issued");

        let p2 = pull_events(
            &mut conn,
            ws,
            sub.subscription_id,
            subscriber,
            p1.next_after_seq,
            2,
            now,
        )
        .await
        .unwrap();
        assert!(!p2.has_more);
        assert_eq!(p2.items.len(), 1);
        assert!(!p2.items[0].redelivered);
        assert_eq!(p2.items[0].event_kind, EventKind::CauseOpened);
        assert_eq!(p2.items[0].change_id, c2);
        assert!(p1.items[1].seq < p2.items[0].seq);

        let expected_ids = [
            (p1.items[0].seq, p1.items[0].event_id),
            (p1.items[1].seq, p1.items[1].event_id),
            (p2.items[0].seq, p2.items[0].event_id),
        ];

        // Crash / no-ack retry: pulling from default acked_seq redelivers exact same event_ids & seqs.
        let redelivery = pull_events(
            &mut conn,
            ws,
            sub.subscription_id,
            subscriber,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert_eq!(redelivery.items.len(), 3);
        assert_ne!(redelivery.delivery_token, Some(tok1));
        for (item, (seq, event_id)) in redelivery.items.iter().zip(expected_ids) {
            assert_eq!(item.seq, seq);
            assert_eq!(item.event_id, event_id);
            assert!(item.redelivered);
        }

        // Ack bounds validation.
        assert!(matches!(
            ack_delivery(
                &mut conn,
                ws,
                sub.subscription_id,
                subscriber,
                -1,
                false,
                now
            )
            .await,
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            ack_delivery(
                &mut conn,
                ws,
                sub.subscription_id,
                subscriber,
                expected_ids[2].0 + 50,
                false,
                now
            )
            .await,
            Err(Error::Invalid(_))
        ));

        // Monotonic idempotent acks.
        let ack2 = ack_delivery(
            &mut conn,
            ws,
            sub.subscription_id,
            subscriber,
            expected_ids[1].0,
            false,
            now,
        )
        .await
        .unwrap();
        assert_eq!(ack2.acked_seq, expected_ids[1].0);

        let ack2_dup = ack_delivery(
            &mut conn,
            ws,
            sub.subscription_id,
            subscriber,
            expected_ids[1].0,
            false,
            now,
        )
        .await
        .unwrap();
        assert_eq!(ack2_dup.acked_seq, expected_ids[1].0);

        let ack1_stale = ack_delivery(
            &mut conn,
            ws,
            sub.subscription_id,
            subscriber,
            expected_ids[0].0,
            false,
            now,
        )
        .await
        .unwrap();
        assert_eq!(ack1_stale.acked_seq, expected_ids[1].0);

        // Next pull starts strictly after expected_ids[1].0.
        let remaining = pull_events(
            &mut conn,
            ws,
            sub.subscription_id,
            subscriber,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert_eq!(remaining.items.len(), 1);
        assert_eq!(remaining.items[0].seq, expected_ids[2].0);
        assert_eq!(remaining.items[0].event_id, expected_ids[2].1);

        ack_delivery(
            &mut conn,
            ws,
            sub.subscription_id,
            subscriber,
            expected_ids[2].0,
            false,
            now,
        )
        .await
        .unwrap();
        let drained = pull_events(
            &mut conn,
            ws,
            sub.subscription_id,
            subscriber,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert!(drained.items.is_empty());
        assert!(drained.delivery_token.is_none());
        assert!(!drained.has_more);
    })
    .await;
}

#[tokio::test]
async fn nack_exponential_backoff_cap_and_ack_reset() {
    isolated(|Db { mut conn, ws, .. }| async move {
        let now = Utc::now().naive_utc();
        let actor = Uuid::now_v7();
        let subscriber = Uuid::now_v7();

        let (v1, _) = insert(&mut conn, ws, note(PROJECT_A, now)).await.unwrap();
        let edge = link(
            &mut conn,
            ws,
            &external("worker-obs", "v1"),
            &Endpoint::knowledge(v1, v1),
            Relation::Basis,
            "basis",
            actor,
        )
        .await
        .unwrap();
        let sub = subscribe(&mut conn, ws, edge, subscriber, "worker", now)
            .await
            .unwrap();
        retire(&mut conn, ws, v1, actor, Some("retire"), now)
            .await
            .unwrap();

        let initial = pull_events(
            &mut conn,
            ws,
            sub.subscription_id,
            subscriber,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert_eq!(initial.items.len(), 1);
        let original_event_id = initial.items[0].event_id;
        let original_seq = initial.items[0].seq;

        // Invalid nack reasons rejected.
        for bad in ["", "   ", "bad\0reason"] {
            assert!(matches!(
                nack_delivery(&mut conn, ws, sub.subscription_id, subscriber, bad, now).await,
                Err(Error::Invalid("invalid nack reason"))
            ));
        }

        // Exponential backoff schedule: 2, 4, 8, 16, 32, 64, 128, 256, 300, 300.
        let long_reason = "e".repeat(700);
        let expected_delays = [2_u64, 4, 8, 16, 32, 64, 128, 256, 300, 300];
        let mut last_retry_at = now;
        for (idx, expected_secs) in expected_delays.into_iter().enumerate() {
            let advice = nack_delivery(
                &mut conn,
                ws,
                sub.subscription_id,
                subscriber,
                &long_reason,
                now,
            )
            .await
            .unwrap();
            assert_eq!(advice.attempt_count, (idx + 1) as i32);
            assert_eq!(advice.retry_after_seconds, expected_secs);
            assert_eq!(
                advice.next_retry_at,
                now + Duration::seconds(expected_secs as i64)
            );
            assert_eq!(advice.last_error.chars().count(), 512);
            last_retry_at = advice.next_retry_at;
        }

        // Pulling before next_retry_at returns empty batch with ceiling retry_after_seconds.
        let blocked = pull_events(
            &mut conn,
            ws,
            sub.subscription_id,
            subscriber,
            None,
            10,
            last_retry_at - Duration::milliseconds(1500),
        )
        .await
        .unwrap();
        assert!(!blocked.gap);
        assert!(!blocked.reconcile_required);
        assert!(blocked.items.is_empty());
        assert_eq!(blocked.retry_after_seconds, Some(2));
        assert!(blocked.delivery_token.is_none());

        // Pulling at next_retry_at succeeds and preserves event_id & seq.
        let resumed = pull_events(
            &mut conn,
            ws,
            sub.subscription_id,
            subscriber,
            None,
            10,
            last_retry_at,
        )
        .await
        .unwrap();
        assert_eq!(resumed.retry_after_seconds, None);
        assert_eq!(resumed.items.len(), 1);
        assert_eq!(resumed.items[0].event_id, original_event_id);
        assert_eq!(resumed.items[0].seq, original_seq);
        assert!(resumed.items[0].redelivered);

        // Ack clears attempt_count, next_retry_at, and last_error.
        ack_delivery(
            &mut conn,
            ws,
            sub.subscription_id,
            subscriber,
            original_seq,
            false,
            last_retry_at,
        )
        .await
        .unwrap();
        let state = subscription(&mut conn, ws, sub.subscription_id, subscriber)
            .await
            .unwrap();
        assert_eq!(state.attempt_count, 0);
        assert!(state.next_retry_at.is_none());
        assert!(state.last_error.is_none());
        assert!(state.delivery_token.is_none());
    })
    .await;
}

#[tokio::test]
async fn pruning_gap_detection_repeatable_read_reconcile_and_full_recovery() {
    isolated(|Db {
        mut conn, ws, url, ..
    }| async move {
        let now = Utc::now().naive_utc();
        let actor = Uuid::now_v7();
        let fast_user = Uuid::now_v7();
        let slow_user = Uuid::now_v7();

        let (v1, _) = insert(&mut conn, ws, note(PROJECT_A, now)).await.unwrap();
        let edge = link(
            &mut conn,
            ws,
            &external("consumer-doc", "v1"),
            &Endpoint::knowledge(v1, v1),
            Relation::Basis,
            "basis",
            actor,
        )
        .await
        .unwrap();

        let sub_fast = subscribe(&mut conn, ws, edge, fast_user, "fast", now)
            .await
            .unwrap();
        let sub_slow = subscribe(&mut conn, ws, edge, slow_user, "slow", now)
            .await
            .unwrap();

        // Emit 3 events: replace v1->v2 (seq1), confirm v2 (seq2), replace v2->v3 (seq3, stays open!).
        let (v2, Some(c1)) = insert(
            &mut conn,
            ws,
            NewKnowledge {
                supersedes: Some(v1),
                change_reason: Some("v2"),
                ..note(PROJECT_A, now)
            },
        )
        .await
        .unwrap() else {
            panic!("expected c1");
        };
        confirm_link(
            &mut conn,
            ws,
            edge,
            &Endpoint::knowledge(v1, v2),
            &[c1],
            actor,
        )
        .await
        .unwrap();
        let (v3, Some(c2)) = insert(
            &mut conn,
            ws,
            NewKnowledge {
                supersedes: Some(v2),
                change_reason: Some("v3"),
                ..note(PROJECT_A, now)
            },
        )
        .await
        .unwrap() else {
            panic!("expected c2");
        };

        let all_events = pull_events(
            &mut conn,
            ws,
            sub_fast.subscription_id,
            fast_user,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert_eq!(all_events.items.len(), 3);
        let (seq1, seq3) = (all_events.items[0].seq, all_events.items[2].seq);

        // Fast subscriber acks up to seq3; slow subscriber only acks seq1.
        ack_delivery(
            &mut conn,
            ws,
            sub_fast.subscription_id,
            fast_user,
            seq3,
            false,
            now,
        )
        .await
        .unwrap();
        let slow_first = pull_events(
            &mut conn,
            ws,
            sub_slow.subscription_id,
            slow_user,
            None,
            1,
            now,
        )
        .await
        .unwrap();
        assert_eq!(slow_first.items[0].seq, seq1);
        ack_delivery(
            &mut conn,
            ws,
            sub_slow.subscription_id,
            slow_user,
            seq1,
            false,
            now,
        )
        .await
        .unwrap();

        // Negative prune rejected; prune seq < seq3 deletes 2 events and sets min_retained_seq = seq3.
        assert!(matches!(
            prune_events(&mut conn, ws, -1, now).await,
            Err(Error::Invalid(_))
        ));
        let deleted = prune_events(&mut conn, ws, seq3, now).await.unwrap();
        assert_eq!(deleted, 2);

        // Fast subscriber (acked_seq == seq3 >= min_retained_seq) has no gap.
        let fast_poll = pull_events(
            &mut conn,
            ws,
            sub_fast.subscription_id,
            fast_user,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert!(!fast_poll.gap);
        assert!(fast_poll.items.is_empty());

        // Cursor ahead of head_seq (epoch/rewind drift) triggers gap = true.
        let ahead_poll = pull_events(
            &mut conn,
            ws,
            sub_fast.subscription_id,
            fast_user,
            Some(seq3 + 100),
            10,
            now,
        )
        .await
        .unwrap();
        assert!(ahead_poll.gap);
        assert!(ahead_poll.reconcile_required);

        // Slow subscriber (acked_seq == seq1 < seq3) hits gap and persists reconcile_required = true.
        let slow_poll = pull_events(
            &mut conn,
            ws,
            sub_slow.subscription_id,
            slow_user,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert!(slow_poll.gap);
        assert!(slow_poll.reconcile_required);
        assert_eq!(slow_poll.watermark_seq, seq3);
        assert!(
            subscription(&mut conn, ws, sub_slow.subscription_id, slow_user)
                .await
                .unwrap()
                .reconcile_required
        );

        // Verify reconcile_snapshot rejects non-REPEATABLE-READ-READ-ONLY caller transactions.
        {
            let mut bad_tx = conn.begin().await.unwrap();
            assert!(matches!(
                reconcile_snapshot(&mut bad_tx, ws, sub_slow.subscription_id, slow_user).await,
                Err(Error::Invalid(_))
            ));
            bad_tx.rollback().await.unwrap();
        }
        {
            let mut writable_rr = conn
                .begin_with("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                .await
                .unwrap();
            assert!(matches!(
                reconcile_snapshot(&mut writable_rr, ws, sub_slow.subscription_id, slow_user).await,
                Err(Error::Invalid(_))
            ));
            writable_rr.rollback().await.unwrap();
        }

        // Verify caller-managed REPEATABLE READ, READ ONLY snapshot isolation holds against concurrent writes!
        let mut reader_conn = PgConnection::connect(&url).await.unwrap();
        let mut rr_tx = reader_conn
            .begin_with("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .await
            .unwrap();
        // Force PostgreSQL to materialize the transaction snapshot before concurrent mutation.
        let _: i32 = sqlx::query_scalar("SELECT 1")
            .fetch_one(&mut *rr_tx)
            .await
            .unwrap();

        // Concurrent writer on `conn` adds an unrelated note + retires it to advance workspace seq!
        let (extra, _) = insert(&mut conn, ws, note(PROJECT_B, now)).await.unwrap();
        let extra_link = link(
            &mut conn,
            ws,
            &external("other", "v1"),
            &Endpoint::knowledge(extra, extra),
            Relation::Mention,
            "extra",
            actor,
        )
        .await
        .unwrap();
        assert_ne!(extra_link, edge);
        retire(&mut conn, ws, extra, actor, Some("concurrent"), now)
            .await
            .unwrap();

        // Frozen snapshot inside rr_tx still sees watermark_seq == seq3!
        let frozen_snap =
            reconcile_snapshot(&mut rr_tx, ws, sub_slow.subscription_id, slow_user)
                .await
                .unwrap();
        rr_tx.commit().await.unwrap();
        assert_eq!(frozen_snap.watermark_seq, seq3);
        assert_eq!(frozen_snap.min_retained_seq, seq3);
        assert!(frozen_snap.complete);
        assert_eq!(frozen_snap.link.state, "review_required");
        assert_eq!(frozen_snap.link.causes.len(), 1);
        assert_eq!(frozen_snap.link.causes[0].change_id, c2);
        assert_eq!(frozen_snap.link.causes[0].successor_id, Some(v3));

        // Standalone reconcile_snapshot on `&mut conn` sees the newer committed watermark_seq (> seq3).
        let live_snap = reconcile_snapshot(&mut conn, ws, sub_slow.subscription_id, slow_user)
            .await
            .unwrap();
        assert!(live_snap.watermark_seq > seq3);

        // Ack above delivered_seq without reconciled=true is rejected; ack within delivered_seq
        // without reconciled=true keeps reconcile_required=true.
        assert!(matches!(
            ack_delivery(
                &mut conn,
                ws,
                sub_slow.subscription_id,
                slow_user,
                live_snap.watermark_seq,
                false,
                now,
            )
            .await,
            Err(Error::Invalid("up_to_seq exceeds delivered sequence"))
        ));
        let not_cleared = ack_delivery(
            &mut conn,
            ws,
            sub_slow.subscription_id,
            slow_user,
            seq1,
            false,
            now,
        )
        .await
        .unwrap();
        assert!(not_cleared.reconcile_required);

        // 2-step reconcile completion with reconciled=true clears reconcile_required!
        let cleared = ack_delivery(
            &mut conn,
            ws,
            sub_slow.subscription_id,
            slow_user,
            live_snap.watermark_seq,
            true,
            now,
        )
        .await
        .unwrap();
        assert!(!cleared.reconcile_required);

        // Prune ALL existing events with an oversized `before_seq` and verify watermark clamping
        // never skips the next future event!
        prune_events(&mut conn, ws, live_snap.watermark_seq + 1000, now)
            .await
            .unwrap();
        confirm_link(
            &mut conn,
            ws,
            edge,
            &Endpoint::knowledge(v1, v3),
            &[c2],
            actor,
        )
        .await
        .unwrap();

        let post_reconcile = pull_events(
            &mut conn,
            ws,
            sub_slow.subscription_id,
            slow_user,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert!(!post_reconcile.gap);
        assert!(!post_reconcile.reconcile_required);
        assert_eq!(post_reconcile.items.len(), 1);
        assert_eq!(post_reconcile.items[0].event_kind, EventKind::CauseClosed);
        assert_eq!(post_reconcile.items[0].change_id, c2);

        // Unrecorded expired knowledge marks `complete = false` in both pull_events and reconcile_snapshot.
        let (due_note, _) = insert(
            &mut conn,
            ws,
            NewKnowledge {
                valid_from: Some(now - Duration::hours(3)),
                valid_until: Some(now + Duration::hours(1)),
                ..note(PROJECT_A, now)
            },
        )
        .await
        .unwrap();
        sqlx::query(
            "UPDATE workspace_live_knowledge SET valid_until = (now() AT TIME ZONE 'UTC') - interval '1 minute'
             WHERE workspace_id = $1 AND knowledge_id = $2",
        )
        .bind(ws)
        .bind(due_note)
        .execute(&mut conn)
        .await
        .unwrap();

        let incomplete_snap =
            reconcile_snapshot(&mut conn, ws, sub_slow.subscription_id, slow_user)
                .await
                .unwrap();
        assert!(!incomplete_snap.complete);
        assert!(incomplete_snap.link.causes.is_empty());
        assert_eq!(incomplete_snap.link.state, "review_required");

        let db_now: NaiveDateTime =
            sqlx::query_scalar("SELECT now() AT TIME ZONE 'UTC'")
                .fetch_one(&mut conn)
                .await
                .unwrap();
        expire(&mut conn, ws, db_now, 10).await.unwrap();

        let complete_snap =
            reconcile_snapshot(&mut conn, ws, sub_slow.subscription_id, slow_user)
                .await
                .unwrap();
        assert!(complete_snap.complete);
        assert_eq!(complete_snap.link.state, "current");
    })
    .await;
}

#[tokio::test]
async fn cursor_drift_beyond_delivered_seq_triggers_gap_and_blocks_unpulled_ack() {
    isolated(|Db { mut conn, ws, .. }| async move {
        let now: NaiveDateTime = sqlx::query_scalar("SELECT now() AT TIME ZONE 'UTC'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        let actor = Uuid::now_v7();
        let subscriber = Uuid::now_v7();

        let (a_v1, _) = insert(&mut conn, ws, note(PROJECT_A, now)).await.unwrap();
        let (b_v1, _) = insert(&mut conn, ws, note(PROJECT_B, now)).await.unwrap();
        let link_a = link(
            &mut conn,
            ws,
            &external("target-client", "v1"),
            &Endpoint::knowledge(a_v1, a_v1),
            Relation::Basis,
            "target link",
            actor,
        )
        .await
        .unwrap();
        let link_b = link(
            &mut conn,
            ws,
            &external("other-client", "v1"),
            &Endpoint::knowledge(b_v1, b_v1),
            Relation::Basis,
            "unrelated link",
            actor,
        )
        .await
        .unwrap();
        assert_ne!(link_a, link_b);

        let sub_a = subscribe(&mut conn, ws, link_a, subscriber, "consumer-a", now)
            .await
            .unwrap();

        // Pull and ack seq1 on link_a (sub_a.delivered_seq == seq1).
        let (a_v2, Some(c1)) = insert(
            &mut conn,
            ws,
            NewKnowledge {
                supersedes: Some(a_v1),
                ..note(PROJECT_A, now)
            },
        )
        .await
        .unwrap() else {
            panic!("expected c1");
        };
        let first_pull = pull_events(
            &mut conn,
            ws,
            sub_a.subscription_id,
            subscriber,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert_eq!(first_pull.items.len(), 1);
        let seq1 = first_pull.items[0].seq;
        ack_delivery(
            &mut conn,
            ws,
            sub_a.subscription_id,
            subscriber,
            seq1,
            false,
            now,
        )
        .await
        .unwrap();

        // Emit seq2 on link_a (unpulled!) + seq3, seq4 on link_b so head_seq == seq4 > seq2 > sub_a.delivered_seq.
        confirm_link(
            &mut conn,
            ws,
            link_a,
            &Endpoint::knowledge(a_v1, a_v2),
            &[c1],
            actor,
        )
        .await
        .unwrap();
        let (b_v2, _) = insert(
            &mut conn,
            ws,
            NewKnowledge {
                supersedes: Some(b_v1),
                ..note(PROJECT_B, now)
            },
        )
        .await
        .unwrap();
        retire(&mut conn, ws, b_v2, actor, Some("retire b_v2"), now)
            .await
            .unwrap();

        let seq2: i64 = sqlx::query_scalar(
            "SELECT MAX(seq) FROM knowledge_change_events WHERE workspace_id = $1 AND link_id = $2",
        )
        .bind(ws)
        .bind(link_a)
        .fetch_one(&mut conn)
        .await
        .unwrap();
        let head_seq: i64 = sqlx::query_scalar(
            "SELECT MAX(seq) FROM knowledge_change_events WHERE workspace_id = $1",
        )
        .bind(ws)
        .fetch_one(&mut conn)
        .await
        .unwrap();
        assert!(seq2 > seq1);
        assert!(head_seq > seq2);

        // Stale post-rewind / skipped-page cursor `after_seq > sub.delivered_seq` (even when <= head_seq)
        // MUST report gap = true instead of silently dropping seq2!
        for drifted in [seq2, head_seq] {
            let drift_page = pull_events(
                &mut conn,
                ws,
                sub_a.subscription_id,
                subscriber,
                Some(drifted),
                10,
                now,
            )
            .await
            .unwrap();
            assert!(drift_page.gap, "expected gap for drifted cursor {drifted}");
            assert!(drift_page.reconcile_required);
            assert!(drift_page.items.is_empty());
        }

        // Unpulled sequence cannot be acked with reconciled = false even though seq2 <= head_seq.
        assert!(matches!(
            ack_delivery(
                &mut conn,
                ws,
                sub_a.subscription_id,
                subscriber,
                seq2,
                false,
                now,
            )
            .await,
            Err(Error::Invalid("up_to_seq exceeds delivered sequence"))
        ));

        // Normal pull from acked_seq delivers seq2 cleanly without loss, and then ack succeeds.
        let valid_page = pull_events(
            &mut conn,
            ws,
            sub_a.subscription_id,
            subscriber,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert!(!valid_page.gap);
        assert_eq!(valid_page.items.len(), 1);
        assert_eq!(valid_page.items[0].seq, seq2);
        ack_delivery(
            &mut conn,
            ws,
            sub_a.subscription_id,
            subscriber,
            seq2,
            false,
            now,
        )
        .await
        .unwrap();
    })
    .await;
}

#[tokio::test]
async fn confirmed_basis_carries_visibility_scope_and_cause_opened_never_leaks_future_closure() {
    isolated(|Db { mut conn, ws, .. }| async move {
        let now: NaiveDateTime = sqlx::query_scalar("SELECT now() AT TIME ZONE 'UTC'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        let actor = Uuid::now_v7();
        let subscriber = Uuid::now_v7();

        // k_v1 (project-a) -> k_v2 (project-a) -> k_v3 (project-b) -> k_v4 (project-a).
        let (k_v1, _) = insert(&mut conn, ws, note(PROJECT_A, now)).await.unwrap();
        let edge = link(
            &mut conn,
            ws,
            &external("scoped-consumer", "v1"),
            &Endpoint::knowledge(k_v1, k_v1),
            Relation::Basis,
            "cross-project evolution",
            actor,
        )
        .await
        .unwrap();
        let sub = subscribe(&mut conn, ws, edge, subscriber, "scoped", now)
            .await
            .unwrap();

        let (k_v2, Some(c1)) = insert(
            &mut conn,
            ws,
            NewKnowledge {
                supersedes: Some(k_v1),
                ..note(PROJECT_A, now)
            },
        )
        .await
        .unwrap() else {
            panic!("expected c1");
        };
        let (k_v3, Some(c2)) = insert(
            &mut conn,
            ws,
            NewKnowledge {
                supersedes: Some(k_v2),
                ..note(PROJECT_B, now)
            },
        )
        .await
        .unwrap() else {
            panic!("expected c2");
        };
        let ep_v3 = Endpoint::knowledge(k_v1, k_v3);
        // Confirm c1 (and c2 if present; note edge still pointed to k_v1, so only c1 was directly marked on edge)
        // onto k_v3 (which lives in project-b!).
        assert_ne!(c1, c2);
        confirm_link(&mut conn, ws, edge, &ep_v3, &[c1], actor)
            .await
            .unwrap();

        // Advance k_v3 (project-b) -> k_v4 (project-a) and confirm onto k_v4 so `edge.basis` is back in project-a.
        let (k_v4, Some(c3)) = insert(
            &mut conn,
            ws,
            NewKnowledge {
                supersedes: Some(k_v3),
                ..note(PROJECT_A, now)
            },
        )
        .await
        .unwrap() else {
            panic!("expected c3");
        };
        let ep_v4 = Endpoint::knowledge(k_v1, k_v4);
        confirm_link(&mut conn, ws, edge, &ep_v4, &[c3], actor)
            .await
            .unwrap();

        let page = pull_events(
            &mut conn,
            ws,
            sub.subscription_id,
            subscriber,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert_eq!(page.items.len(), 4);

        // Historical CauseOpened events must NEVER leak post-hoc closure metadata.
        for opened in [&page.items[0], &page.items[2]] {
            assert_eq!(opened.event_kind, EventKind::CauseOpened);
            assert!(opened.confirmed_basis.is_none());
            assert!(opened.confirmed_basis_scope.is_none());
            assert!(opened.confirmed_basis_project_id.is_none());
            assert!(opened.closed_by.is_none());
            assert!(opened.closed_at.is_none());
        }

        // First CauseClosed was confirmed onto k_v3 (project-b), even though current edge.basis is k_v4 (project-a)!
        let closed_c1 = &page.items[1];
        assert_eq!(closed_c1.event_kind, EventKind::CauseClosed);
        assert_eq!(closed_c1.change_id, c1);
        assert_eq!(closed_c1.basis_project_id.as_deref(), Some("project-a"));
        assert_eq!(closed_c1.confirmed_basis.as_ref(), Some(&ep_v3));
        assert_eq!(closed_c1.confirmed_basis_scope.as_deref(), Some("project"));
        assert_eq!(
            closed_c1.confirmed_basis_project_id.as_deref(),
            Some("project-b")
        );
        assert_eq!(closed_c1.closed_by, Some(actor));
        assert!(closed_c1.closed_at.is_some());

        // Second CauseClosed was confirmed onto k_v4 (project-a).
        let closed_c3 = &page.items[3];
        assert_eq!(closed_c3.event_kind, EventKind::CauseClosed);
        assert_eq!(closed_c3.change_id, c3);
        assert_eq!(closed_c3.confirmed_basis.as_ref(), Some(&ep_v4));
        assert_eq!(closed_c3.confirmed_basis_scope.as_deref(), Some("project"));
        assert_eq!(
            closed_c3.confirmed_basis_project_id.as_deref(),
            Some("project-a")
        );
    })
    .await;
}

#[tokio::test]
async fn subscribe_starts_at_workspace_head_seq_avoiding_spurious_prune_gap() {
    isolated(|Db { mut conn, ws, .. }| async move {
        let now: NaiveDateTime = sqlx::query_scalar("SELECT now() AT TIME ZONE 'UTC'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        let actor = Uuid::now_v7();
        let subscriber = Uuid::now_v7();

        let (a_v1, _) = insert(&mut conn, ws, note(PROJECT_A, now)).await.unwrap();
        let (b_v1, _) = insert(&mut conn, ws, note(PROJECT_B, now)).await.unwrap();
        let link_a = link(
            &mut conn,
            ws,
            &external("link-a-doc", "v1"),
            &Endpoint::knowledge(a_v1, a_v1),
            Relation::Basis,
            "link a",
            actor,
        )
        .await
        .unwrap();
        let link_b = link(
            &mut conn,
            ws,
            &external("link-b-doc", "v1"),
            &Endpoint::knowledge(b_v1, b_v1),
            Relation::Basis,
            "link b",
            actor,
        )
        .await
        .unwrap();
        assert_ne!(link_a, link_b);

        // Advance workspace head_seq via events on link_a while link_b has 0 events and 0 open causes.
        let (a_v2, Some(c_a)) = insert(
            &mut conn,
            ws,
            NewKnowledge {
                supersedes: Some(a_v1),
                ..note(PROJECT_A, now)
            },
        )
        .await
        .unwrap() else {
            panic!("expected c_a");
        };
        confirm_link(
            &mut conn,
            ws,
            link_a,
            &Endpoint::knowledge(a_v1, a_v2),
            &[c_a],
            actor,
        )
        .await
        .unwrap();

        let head_seq: i64 = sqlx::query_scalar(
            "SELECT MAX(seq) FROM knowledge_change_events WHERE workspace_id = $1",
        )
        .bind(ws)
        .fetch_one(&mut conn)
        .await
        .unwrap();
        assert!(head_seq >= 2);

        // Subscribing to link_b starts at workspace head_seq (not 0), so pruning link_a's older events
        // does not force sub_b into a spurious gap reconcile.
        let sub_b = subscribe(&mut conn, ws, link_b, subscriber, "consumer-b", now)
            .await
            .unwrap();
        assert!(!sub_b.reconcile_required);
        assert_eq!(sub_b.acked_seq, head_seq);
        assert_eq!(sub_b.delivered_seq, head_seq);

        let pruned = prune_events(&mut conn, ws, head_seq, now).await.unwrap();
        assert_eq!(pruned, 1);

        let idle_poll = pull_events(
            &mut conn,
            ws,
            sub_b.subscription_id,
            subscriber,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert!(!idle_poll.gap);
        assert!(!idle_poll.reconcile_required);
        assert!(idle_poll.items.is_empty());

        // Subsequent events on link_b are delivered normally.
        let (_, _, c_b) = retire(&mut conn, ws, b_v1, actor, Some("retire b_v1"), now)
            .await
            .unwrap();
        let next_poll = pull_events(
            &mut conn,
            ws,
            sub_b.subscription_id,
            subscriber,
            None,
            10,
            now,
        )
        .await
        .unwrap();
        assert!(!next_poll.gap);
        assert_eq!(next_poll.items.len(), 1);
        assert_eq!(next_poll.items[0].change_id, c_b);
        assert!(next_poll.items[0].seq > head_seq);
    })
    .await;
}
