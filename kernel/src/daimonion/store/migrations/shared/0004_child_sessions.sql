-- Shared database, migration 0004: child sessions.
--
-- A subagent's work is a session of its own that names the session it was
-- started from. A child is in its parent's namespace and project. Empty for
-- every session the owner started.
--
-- The registry login may already read and add sessions; the new column needs
-- no grant of its own.

ALTER TABLE sessions
    ADD COLUMN parent_id uuid REFERENCES sessions (id);

-- "The children of this session", and the lists that leave children out.
CREATE INDEX sessions_by_parent ON sessions (parent_id) WHERE parent_id IS NOT NULL;

-- The sessions of a project, or with no project, for the owner's lists.
CREATE INDEX sessions_by_project ON sessions (namespace, project_id);
