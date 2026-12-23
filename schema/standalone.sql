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
