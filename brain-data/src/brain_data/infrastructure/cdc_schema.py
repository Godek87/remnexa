"""Административная миграция CDC control schema v1 без удаления данных."""

from typing import TYPE_CHECKING

from brain_data.infrastructure.cdc_postgres import _schema_name

if TYPE_CHECKING:
    import psycopg


def install_cdc_schema(
    connection: psycopg.Connection, *, schema: str, app_role: str
) -> None:
    """Устанавливает checkpoint/immutable batch, FORCE RLS и минимальные grants.

    Commit принадлежит вызывающему оператору. Runtime роль должна существовать
    заранее и не совпадать с владельцем. Rollback не удаляет старые данные.
    """
    from psycopg import sql

    _schema_name(schema)
    owner = connection.execute("SELECT current_user").fetchone()
    if owner is None or owner[0] == app_role:
        raise ValueError("runtime роль не должна владеть CDC schema")
    connection.execute(
        sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema))
    )
    connection.execute(
        sql.SQL("REVOKE CREATE ON SCHEMA {} FROM PUBLIC").format(sql.Identifier(schema))
    )
    connection.execute(
        sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
            sql.Identifier(schema), sql.Identifier(app_role)
        )
    )
    definitions = {
        "streams": (
            "tenant_id text NOT NULL, source_id text NOT NULL, table_spec "
            "jsonb NOT NULL, generation bigint NOT NULL DEFAULT 0, "
            "snapshot jsonb, PRIMARY KEY(tenant_id,source_id)"
        ),
        "batches": (
            "tenant_id text NOT NULL, source_id text NOT NULL, generation "
            "bigint NOT NULL, event_id text NOT NULL, envelope jsonb NOT "
            "NULL, published boolean NOT NULL DEFAULT false, PRIMARY "
            "KEY(tenant_id,source_id,generation), "
            "UNIQUE(tenant_id,event_id)"
        ),
    }
    for table, definition in definitions.items():
        target = sql.Identifier(schema, table)
        connection.execute(
            sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(
                target, sql.SQL(definition)
            )
        )
        connection.execute(
            sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(target)
        )
        connection.execute(
            sql.SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(target)
        )
        connection.execute(
            sql.SQL("DROP POLICY IF EXISTS tenant_isolation ON {}").format(target)
        )
        connection.execute(
            sql.SQL(
                "CREATE POLICY tenant_isolation ON {} USING "
                "(tenant_id=current_setting('app.tenant_id',true)) WITH CHECK "
                "(tenant_id=current_setting('app.tenant_id',true))"
            ).format(target)
        )
        connection.execute(sql.SQL("REVOKE ALL ON {} FROM PUBLIC").format(target))
        connection.execute(
            sql.SQL("REVOKE ALL ON {} FROM {}").format(target, sql.Identifier(app_role))
        )
        privileges = (
            "SELECT, INSERT, UPDATE"
            if table == "streams"
            else "SELECT, INSERT, UPDATE(published)"
        )
        connection.execute(
            sql.SQL("GRANT {} ON {} TO {}").format(
                sql.SQL(privileges), target, sql.Identifier(app_role)
            )
        )
    connection.execute(
        sql.SQL("""CREATE OR REPLACE FUNCTION {}() RETURNS trigger
      LANGUAGE plpgsql AS $guard$ BEGIN
      IF TG_OP='DELETE' THEN RAISE EXCEPTION 'CDC batch is immutable'; END IF;
      IF (to_jsonb(NEW)-'published') IS DISTINCT FROM (to_jsonb(OLD)-'published')
         OR (OLD.published AND NOT NEW.published)
      THEN RAISE EXCEPTION 'CDC batch is immutable'; END IF;
      RETURN NEW; END; $guard$""").format(sql.Identifier(schema, "batch_guard"))
    )
    connection.execute(
        sql.SQL(
            "CREATE OR REPLACE TRIGGER batch_guard BEFORE UPDATE OR DELETE "
            "ON {} FOR EACH ROW EXECUTE FUNCTION {}()"
        ).format(
            sql.Identifier(schema, "batches"), sql.Identifier(schema, "batch_guard")
        )
    )
