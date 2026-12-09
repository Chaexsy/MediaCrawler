from alembic import context

context.configure(
    connection=context.config.attributes["connection"], version_table="crawler_schema_version"
)
with context.begin_transaction():
    context.run_migrations()
