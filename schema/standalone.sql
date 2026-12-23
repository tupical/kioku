-- Standalone bootstrap only. Cloud migrations belong to cloud-auth.
CREATE TABLE workspace_live_knowledge (
    knowledge_id          UUID PRIMARY KEY,
    series_id             UUID NOT NULL,
    workspace_id          UUID NOT NULL,
    kind                  TEXT NOT NULL,
    title                 TEXT NOT NULL,
    summary               TEXT NOT NULL DEFAULT '',
    body                  TEXT NOT NULL DEFAULT '',
    created_by_account_id UUID NOT NULL,
    created_at            TIMESTAMP NOT NULL,
    updated_at            TIMESTAMP NOT NULL,
    scope                 TEXT NOT NULL DEFAULT 'workspace',
    project_id            TEXT,
    plan_id               TEXT,
    run_id                TEXT,
    superseded_by         UUID,
    last_verified         TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    retired_at            TIMESTAMP,
    maturity              TEXT NOT NULL DEFAULT 'consolidated',
    owner_account_id      UUID,
    applies_to            TEXT NOT NULL DEFAULT 'project',
    applicability_ref     TEXT,
    source_kind           TEXT,
    source_ref            TEXT,
    source_revision       TEXT,
    change_reason         TEXT,
    valid_from            TIMESTAMP,
    valid_until           TIMESTAMP,
    confirmed_by          UUID,
    confirmed_at          TIMESTAMP,
    CHECK (applies_to IN ('project', 'direction', 'industry')),
    CHECK (applies_to = 'project' OR
           (applicability_ref IS NOT NULL AND applicability_ref ~ '[^[:space:]]')),
    CHECK (source_kind IN ('git', 'url', 'observation', 'unknown')),
    CHECK (source_kind IS NOT NULL OR (source_ref IS NULL AND source_revision IS NULL)),
    CHECK (valid_until > valid_from),
    CHECK ((confirmed_by IS NULL) = (confirmed_at IS NULL)),
    CONSTRAINT workspace_live_knowledge_scope_check
        CHECK (scope IN ('workspace', 'project')),
    CONSTRAINT workspace_live_knowledge_scope_project_check
        CHECK ((scope = 'workspace' AND project_id IS NULL)
            OR (scope = 'project' AND project_id IS NOT NULL AND btrim(project_id) <> '')),
    CONSTRAINT workspace_live_knowledge_not_self_superseded_check
        CHECK (superseded_by IS NULL OR superseded_by <> knowledge_id),
    UNIQUE (workspace_id, knowledge_id),
    CONSTRAINT workspace_live_knowledge_superseded_by_same_workspace_fk
        FOREIGN KEY (workspace_id, superseded_by)
        REFERENCES workspace_live_knowledge(workspace_id, knowledge_id),
    CONSTRAINT workspace_live_knowledge_maturity_check
        CHECK (maturity IN ('raw', 'consolidated'))
);

CREATE INDEX idx_workspace_live_knowledge_workspace_updated
    ON workspace_live_knowledge(workspace_id, updated_at);
CREATE INDEX idx_workspace_live_knowledge_active_scope_updated
    ON workspace_live_knowledge(workspace_id, scope, project_id, updated_at DESC)
    WHERE superseded_by IS NULL;
CREATE INDEX idx_workspace_live_knowledge_active_plan_updated
    ON workspace_live_knowledge(workspace_id, plan_id, updated_at DESC)
    WHERE plan_id IS NOT NULL AND superseded_by IS NULL AND retired_at IS NULL;
CREATE INDEX idx_workspace_live_knowledge_consolidated_scope_updated
    ON workspace_live_knowledge(workspace_id, scope, project_id, updated_at DESC)
    WHERE maturity = 'consolidated' AND superseded_by IS NULL AND retired_at IS NULL;

CREATE INDEX knowledge_due ON workspace_live_knowledge(workspace_id, valid_until, knowledge_id)
    WHERE retired_at IS NULL AND superseded_by IS NULL AND valid_until IS NOT NULL;

CREATE TYPE knowledge_endpoint AS (owner text, kind text, id text, version text);

CREATE TABLE knowledge_links (
    workspace_id uuid NOT NULL,
    link_id uuid NOT NULL,
    dependent knowledge_endpoint NOT NULL,
    basis knowledge_endpoint NOT NULL,
    relation text NOT NULL CHECK (relation IN ('basis', 'mention')),
    reason text NOT NULL CHECK (btrim(reason) <> ''),
    created_by uuid NOT NULL,
    created_at timestamp NOT NULL,
    checked_by uuid NOT NULL,
    checked_at timestamp NOT NULL,
    PRIMARY KEY (workspace_id, link_id)
);
CREATE UNIQUE INDEX knowledge_link_identity ON knowledge_links
    (workspace_id, dependent, ((basis).owner), ((basis).kind), ((basis).id), relation);
CREATE INDEX knowledge_reverse ON knowledge_links(workspace_id, basis, link_id);
CREATE INDEX knowledge_dependencies ON knowledge_links(workspace_id, dependent, link_id);

CREATE TABLE knowledge_changes (
    workspace_id uuid NOT NULL,
    change_id uuid NOT NULL,
    kind text NOT NULL CHECK (kind IN ('replaced', 'retired', 'expired')),
    previous_id uuid NOT NULL,
    successor_id uuid,
    reason text NOT NULL,
    actor uuid,
    changed_at timestamp NOT NULL,
    complete boolean NOT NULL DEFAULT false,
    PRIMARY KEY (workspace_id, change_id),
    UNIQUE (workspace_id, previous_id, kind),
    FOREIGN KEY (workspace_id, previous_id) REFERENCES workspace_live_knowledge(workspace_id, knowledge_id),
    FOREIGN KEY (workspace_id, successor_id) REFERENCES workspace_live_knowledge(workspace_id, knowledge_id),
    CHECK ((kind = 'replaced') = (successor_id IS NOT NULL)),
    CHECK ((kind = 'expired') = (actor IS NULL))
);
CREATE INDEX knowledge_pending ON knowledge_changes(workspace_id, change_id) WHERE NOT complete;

CREATE TABLE knowledge_link_causes (
    workspace_id uuid NOT NULL,
    change_id uuid NOT NULL,
    link_id uuid NOT NULL,
    via_link_id uuid,
    basis knowledge_endpoint NOT NULL,
    closed_by uuid,
    closed_at timestamp,
    confirmed_basis knowledge_endpoint,
    PRIMARY KEY (workspace_id, change_id, link_id),
    FOREIGN KEY (workspace_id, change_id) REFERENCES knowledge_changes,
    FOREIGN KEY (workspace_id, link_id) REFERENCES knowledge_links,
    FOREIGN KEY (workspace_id, change_id, via_link_id) REFERENCES knowledge_link_causes,
    CHECK ((closed_by IS NULL) = (closed_at IS NULL) AND
           (closed_by IS NULL) = (confirmed_basis IS NULL))
);
CREATE INDEX knowledge_open ON knowledge_link_causes(workspace_id, link_id, change_id)
    WHERE closed_at IS NULL;

-- Finished rows remain the visited set for this change.
CREATE TABLE knowledge_walk (
    workspace_id uuid NOT NULL,
    change_id uuid NOT NULL,
    node knowledge_endpoint NOT NULL,
    via_link_id uuid NOT NULL,
    after_link uuid,
    done boolean NOT NULL DEFAULT false,
    PRIMARY KEY (workspace_id, change_id, node),
    FOREIGN KEY (workspace_id, change_id, via_link_id) REFERENCES knowledge_link_causes
);
CREATE INDEX knowledge_frontier ON knowledge_walk(workspace_id, change_id, via_link_id) WHERE NOT done;

CREATE TABLE knowledge_change_events (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    workspace_id uuid NOT NULL,
    event_id uuid NOT NULL,
    change_id uuid NOT NULL,
    link_id uuid NOT NULL,
    event_kind text NOT NULL CHECK (event_kind IN ('cause_opened', 'cause_closed')),
    created_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    UNIQUE (workspace_id, event_id),
    FOREIGN KEY (workspace_id, change_id) REFERENCES knowledge_changes,
    FOREIGN KEY (workspace_id, link_id) REFERENCES knowledge_links
);
CREATE INDEX knowledge_change_events_ws_seq
    ON knowledge_change_events(workspace_id, seq);
CREATE INDEX knowledge_change_events_link_seq
    ON knowledge_change_events(workspace_id, link_id, seq);

CREATE TABLE knowledge_event_watermarks (
    workspace_id uuid PRIMARY KEY,
    min_retained_seq bigint NOT NULL DEFAULT 0 CHECK (min_retained_seq >= 0),
    updated_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC')
);

CREATE TABLE knowledge_link_subscriptions (
    workspace_id uuid NOT NULL,
    subscription_id uuid NOT NULL,
    link_id uuid NOT NULL,
    subscriber_account_id uuid NOT NULL,
    consumer text NOT NULL CHECK (btrim(consumer) <> ''),
    acked_seq bigint NOT NULL DEFAULT 0 CHECK (acked_seq >= 0),
    delivered_seq bigint NOT NULL DEFAULT 0 CHECK (delivered_seq >= 0),
    delivery_token uuid,
    attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_retry_at timestamp,
    last_error text,
    reconcile_required boolean NOT NULL DEFAULT false,
    created_at timestamp NOT NULL,
    updated_at timestamp NOT NULL,
    revoked_at timestamp,
    PRIMARY KEY (workspace_id, subscription_id),
    FOREIGN KEY (workspace_id, link_id) REFERENCES knowledge_links
);
CREATE UNIQUE INDEX knowledge_link_sub_active
    ON knowledge_link_subscriptions(workspace_id, link_id, subscriber_account_id, consumer)
    WHERE revoked_at IS NULL;
CREATE INDEX knowledge_link_sub_owner
    ON knowledge_link_subscriptions(workspace_id, subscriber_account_id, link_id)
    WHERE revoked_at IS NULL;
