"""Schema migration and evolution helpers."""

from __future__ import annotations

from typing import Dict, List, Tuple

from .logging_utils import logger
from .runtime import get_delta_table_class, get_spark


class SchemaMigrationManager:
    """Detect and apply safe schema migration commands."""

    def __init__(self, migrations_path: str = "Files/schema_migrations"):
        self.migrations_path = migrations_path

    def detect_breaking_changes(self, current_schema, new_schema) -> List[str]:
        breaking_changes: List[str] = []
        current_fields = {field.name.upper(): field for field in current_schema.fields}
        new_fields = {field.name.upper(): field for field in new_schema.fields}
        for field_name, current_field in current_fields.items():
            if field_name in new_fields:
                new_field = new_fields[field_name]
                if str(current_field.dataType) != str(new_field.dataType):
                    breaking_changes.append(f"TYPE_CHANGE: {field_name} from {current_field.dataType} to {new_field.dataType}")
                if current_field.nullable and not new_field.nullable:
                    breaking_changes.append(f"NULLABLE_CHANGE: {field_name} from nullable to non-nullable")
            elif not current_field.nullable:
                breaking_changes.append(f"COLUMN_REMOVED: Required column {field_name} removed")
        return breaking_changes

    def detect_safe_changes(self, current_schema, new_schema) -> List[str]:
        current_names = {field.name.upper() for field in current_schema.fields}
        new_names = {field.name.upper() for field in new_schema.fields}
        return [f"COLUMN_ADDED: {name}" for name in sorted(new_names - current_names)]

    def apply_migration(self, table_path: str, migration_commands: List[str]) -> bool:
        spark = get_spark()
        success = True
        for command in migration_commands:
            command = command.strip()
            if not command:
                continue
            try:
                spark.sql(command.replace("{table}", f"delta.`{table_path}`"))
            except Exception as exc:
                logger.error(f"Migration command failed: {exc}", command=command)
                success = False
        return success

    def generate_add_column_sql(self, table_path: str, column_name: str, data_type: str, comment: str = None) -> str:
        sql = f"ALTER TABLE delta.`{table_path}` ADD COLUMN `{column_name}` {data_type}"
        if comment:
            sql += f" COMMENT '{comment}'"
        return sql

    def validate_schema_evolution(self, table_path: str, incoming_df, config: Dict) -> Tuple[bool, List[str]]:
        try:
            spark = get_spark()
            DeltaTable = get_delta_table_class()
            if not DeltaTable.isDeltaTable(spark, table_path):
                return True, []
            current_schema = spark.read.format("delta").load(table_path).schema
            breaking = self.detect_breaking_changes(current_schema, incoming_df.schema)
            if breaking:
                logger.warning("Breaking schema changes detected", changes=breaking)
                return False, breaking
            safe = self.detect_safe_changes(current_schema, incoming_df.schema)
            if safe:
                logger.info("Safe schema evolution detected", changes=safe)
            return True, []
        except Exception as exc:
            logger.warning(f"Schema validation error: {exc}")
            return True, [str(exc)]

