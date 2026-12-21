-- M15 pilot: independent trace authorization catalog; not a billing authority.
-- Apply after 010. Provision login credentials separately; none are created here.
BEGIN;

DO $roles$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'llm_telemetry_trace_authz_reader') THEN
        CREATE ROLE llm_telemetry_trace_authz_reader NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT;
    ELSIF EXISTS (
        SELECT 1 FROM pg_catalog.pg_roles
        WHERE rolname = 'llm_telemetry_trace_authz_reader'
          AND (rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls OR rolinherit)
    ) THEN
        RAISE EXCEPTION 'unsafe existing trace authorization reader role';
    END IF;
END
$roles$;

CREATE TABLE public.trace_principal_bindings (
    revision BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    issuer TEXT COLLATE "C" NOT NULL CHECK (octet_length(issuer) BETWEEN 9 AND 2048),
    subject TEXT COLLATE "C" NOT NULL CHECK (octet_length(subject) BETWEEN 1 AND 255 AND subject ~ '^[!-~]+$'),
    principal_class TEXT COLLATE "C" NOT NULL CHECK (principal_class IN ('workload', 'human')),
    tenant_id TEXT COLLATE "C" NOT NULL CHECK (tenant_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'),
    project_id TEXT COLLATE "C" NOT NULL CHECK (project_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at TIMESTAMPTZ CHECK (revoked_at >= created_at)
);

CREATE UNIQUE INDEX trace_one_active_workload
    ON public.trace_principal_bindings (issuer, subject)
    WHERE principal_class = 'workload' AND revoked_at IS NULL;

CREATE UNIQUE INDEX trace_one_active_human_project
    ON public.trace_principal_bindings (issuer, subject, project_id)
    WHERE principal_class = 'human' AND revoked_at IS NULL;

CREATE VIEW public.trace_active_bindings WITH (security_barrier = true) AS
    SELECT issuer, subject, principal_class, tenant_id, project_id, revision
    FROM public.trace_principal_bindings
    WHERE revoked_at IS NULL;

REVOKE CREATE ON SCHEMA public FROM PUBLIC, llm_telemetry_trace_authz_reader;
GRANT USAGE ON SCHEMA public TO llm_telemetry_trace_authz_reader;
REVOKE ALL ON TABLE public.trace_principal_bindings, public.trace_active_bindings,
    public.usage_ledger, public.event_outbox
FROM PUBLIC, llm_telemetry_trace_authz_reader;
REVOKE ALL ON SEQUENCE public.trace_principal_bindings_revision_seq
FROM PUBLIC, llm_telemetry_trace_authz_reader;
GRANT SELECT ON TABLE public.trace_active_bindings TO llm_telemetry_trace_authz_reader;

COMMIT;
