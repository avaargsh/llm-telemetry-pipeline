-- M15 C2 candidate: DBA-provisioned project storage identities.
-- No automatic backfill or routing change. Existing tenant-only data is not
-- authorized by this registry. Apply using the controlled migration owner.
BEGIN;
DO $guard$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = session_user AND rolsuper) THEN
        RAISE EXCEPTION 'migration 013 requires a PostgreSQL superuser' USING ERRCODE = '42501';
    END IF;
END
$guard$;

CREATE TABLE public.trace_storage_scopes (
    tenant_id text COLLATE "C" NOT NULL CHECK (tenant_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'),
    project_id text COLLATE "C" NOT NULL CHECK (project_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'),
    storage_scope_id text COLLATE "C" NOT NULL DEFAULT ('s_' || replace(pg_catalog.gen_random_uuid()::text, '-', ''))
        CHECK (storage_scope_id ~ '^s_[0-9a-f]{32}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, project_id),
    UNIQUE (storage_scope_id)
);

CREATE FUNCTION public.trace_storage_scope_immutable() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $body$
BEGIN
    RAISE EXCEPTION 'trace storage scope is immutable' USING ERRCODE = '55000';
END
$body$;

CREATE TRIGGER trace_storage_scope_no_mutation
BEFORE UPDATE OR DELETE OR TRUNCATE ON public.trace_storage_scopes
FOR EACH STATEMENT EXECUTE FUNCTION public.trace_storage_scope_immutable();

CREATE VIEW public.trace_active_storage_bindings WITH (security_barrier = true) AS
    SELECT b.issuer, b.subject, b.principal_class, b.tenant_id, b.project_id, b.revision, s.storage_scope_id
    FROM public.trace_active_bindings b
    JOIN public.trace_storage_scopes s
      ON s.tenant_id = b.tenant_id AND s.project_id = b.project_id;

REVOKE ALL ON TABLE public.trace_storage_scopes, public.trace_active_storage_bindings
FROM PUBLIC, llm_telemetry_trace_authz_reader, llm_telemetry_trace_authz_admin,
    llm_telemetry_trace_authz_mutator, llm_telemetry_trace_authz_auditor;
REVOKE ALL ON FUNCTION public.trace_storage_scope_immutable()
FROM PUBLIC, llm_telemetry_trace_authz_reader, llm_telemetry_trace_authz_admin,
    llm_telemetry_trace_authz_mutator, llm_telemetry_trace_authz_auditor;
GRANT SELECT ON public.trace_active_storage_bindings TO llm_telemetry_trace_authz_reader;
COMMIT;
