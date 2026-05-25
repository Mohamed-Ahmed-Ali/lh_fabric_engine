"""Dynamic Lakehouse table access helpers."""

from __future__ import annotations

from typing import Dict, List, Optional, Any

from .logging_utils import logger
from .runtime import get_delta_table_class, get_notebookutils, get_spark


class TableAccessor:
    """Wrap a single Delta table path with Spark read helpers."""

    def __init__(self, abfs_path: str, schema_name: str, table_name: str):
        self.abfs_path = abfs_path
        self.schema_name = schema_name
        self.table_name = table_name
        self.identifier = f"{schema_name}.{table_name}"

    def path(self) -> str:
        return self.abfs_path

    def df(self):
        spark = get_spark()
        return spark.read.format("delta").load(self.abfs_path)

    def sdf(self):
        spark = get_spark()
        return spark.readStream.format("delta").load(self.abfs_path)

    def dt(self):
        spark = get_spark()
        DeltaTable = get_delta_table_class()
        return DeltaTable.forPath(spark, self.abfs_path)

    def delete_table(self) -> None:
        notebookutils = get_notebookutils()
        if not notebookutils.fs.exists(self.abfs_path):
            raise FileNotFoundError(f"Path not found: {self.abfs_path}")
        notebookutils.fs.rm(self.abfs_path, recurse=True)
        logger.info(f"Deleted table: {self.identifier}")

    def __repr__(self) -> str:
        return f"TableAccessor({self.identifier})"


class SchemaAccessor:
    """Attribute access to tables within a schema."""

    def __init__(self, schema_tables: Dict[str, str], lakehouse_path: Optional[str], schema_name: str):
        self._schema_tables = schema_tables
        self._lakehouse_path = lakehouse_path
        self._schema_name = schema_name

    def __getattr__(self, table_name: str) -> TableAccessor:
        if table_name.startswith("_"):
            raise AttributeError(table_name)
        if table_name in self._schema_tables:
            return TableAccessor(self._schema_tables[table_name], self._schema_name, table_name)
        raise AttributeError(
            f"Table '{table_name}' not found in schema '{self._schema_name}'. "
            f"Available: {list(self._schema_tables.keys())}"
        )

    def get_table(self, table_name: str) -> TableAccessor:
        return self.__getattr__(table_name)

    def path(self) -> str:
        if self._lakehouse_path:
            return f"{self._lakehouse_path}/Tables/{self._schema_name}"
        raise ValueError(f"Lakehouse path not found for schema '{self._schema_name}'")

    def create_table(self, table_name: str, schema, enable_cdf: bool = True) -> TableAccessor:
        if table_name in self._schema_tables:
            raise ValueError(f"Table '{table_name}' already exists.")
        spark = get_spark()
        table_path = f"{self.path()}/{table_name}"
        empty_df = spark.createDataFrame([], schema)
        (
            empty_df.write.format("delta")
            .option("mergeSchema", "true")
            .option("delta.enableChangeDataFeed", str(enable_cdf).lower())
            .mode("overwrite")
            .save(table_path)
        )
        self._schema_tables[table_name] = table_path
        logger.info(f"Created table: {self._schema_name}.{table_name}")
        return TableAccessor(table_path, self._schema_name, table_name)

    def list_tables(self) -> List[str]:
        return sorted([table for table in self._schema_tables if table is not None])

    def __repr__(self) -> str:
        return f"SchemaAccessor(schema={self._schema_name}, tables={self.list_tables()})"


class TablePath:
    """Discover and cache Fabric Lakehouse schemas and tables."""

    def __init__(self, lakehouse_filter: Optional[List[str]] = None, auto_discover: bool = True):
        self._schema_table_map: Dict[str, Dict[str, str]] = {}
        self._lakehouse_paths: Dict[str, str] = {}
        self._lakehouse_filter = lakehouse_filter
        if auto_discover:
            self.refresh()

    def refresh(self) -> "TablePath":
        """Refresh discovered Lakehouse table metadata."""

        self._schema_table_map = {}
        self._lakehouse_paths = {}
        try:
            notebookutils = get_notebookutils()
            for lakehouse in notebookutils.lakehouse.list():
                if self._lakehouse_filter and lakehouse.displayName not in self._lakehouse_filter:
                    continue
                abfs_base = lakehouse.properties.get("abfsPath", "")
                if not abfs_base:
                    continue
                try:
                    entries = notebookutils.fs.ls(f"{abfs_base}/Tables")
                except Exception:
                    continue
                for entry in entries:
                    entry_name = entry.name.rstrip("/")
                    self._lakehouse_paths.setdefault("default", abfs_base)
                    self._lakehouse_paths.setdefault("dbo", abfs_base)
                    self._schema_table_map.setdefault("default", {})
                    self._schema_table_map.setdefault("dbo", {})
                    
                    try:
                        contents = notebookutils.fs.ls(entry.path)
                        has_delta = any(c.name.rstrip("/") == "_delta_log" for c in contents)
                    except Exception:
                        has_delta = False
                        
                    if has_delta:
                        self._schema_table_map["default"][entry_name] = entry.path
                        self._schema_table_map["dbo"][entry_name] = entry.path
                    else:
                        schema_name = entry_name
                        self._lakehouse_paths.setdefault(schema_name, abfs_base)
                        self._schema_table_map.setdefault(schema_name, {})
                        try:
                            tables = notebookutils.fs.ls(entry.path)
                            for table_entry in tables:
                                table_name = table_entry.name.rstrip("/")
                                try:
                                    table_contents = notebookutils.fs.ls(table_entry.path)
                                    is_delta = any(c.name.rstrip("/") == "_delta_log" for c in table_contents)
                                except Exception:
                                    is_delta = False
                                if is_delta:
                                    self._schema_table_map[schema_name][table_name] = table_entry.path
                        except Exception:
                            pass
            logger.info(f"TablePath dynamic discovery initialized: {len(self._schema_table_map)} schema(s) cached.")
        except Exception as exc:
            logger.warning(f"TablePath initialization skipped/errored: {exc}")
        return self

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        if name in self._schema_table_map or name in self._lakehouse_paths:
            return SchemaAccessor(
                self._schema_table_map.get(name, {}),
                self._lakehouse_paths.get(name),
                name,
            )
        for default_schema in ("default", "dbo"):
            default_tables = self._schema_table_map.get(default_schema, {})
            if name in default_tables:
                return TableAccessor(default_tables[name], default_schema, name)
        raise AttributeError(f"Schema or flat table '{name}' not found. Available: {list(self._schema_table_map.keys())}")

    def list_schemas(self) -> List[str]:
        return sorted(self._schema_table_map.keys())

    def __repr__(self) -> str:
        return f"TablePath(schemas={self.list_schemas()})"

