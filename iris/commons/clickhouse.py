import asyncio
import os
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from logging import LoggerAdapter
from pathlib import Path
from typing import Any
from uuid import uuid4

import aiofiles.os
from diamond_miner.defaults import UNIVERSE_SUBSET
from diamond_miner.queries import (
    CreateTables,
    DropTables,
    InsertLinks,
    InsertPrefixes,
    Query,
    StoragePolicy,
    links_table,
    prefixes_table,
    probes_table,
    results_table,
)
from diamond_miner.queries.delete_probes import DeleteProbes
from diamond_miner.subsets import subsets_for
from pych_client import AsyncClickHouseClient, ClickHouseClient

from iris.commons.filesplit import split_compressed_file
from iris.commons.settings import CommonSettings, fault_tolerant

# Number of inserted blocks whose hash is remembered by the results table.
# An insert of a block already in this window is ignored, so loading the same
# results file twice (e.g. when a worker task is retried) does not duplicate
# rows. A block holds about one million rows, and a round inserts much fewer
# than 10,000 blocks.
RESULTS_DEDUPLICATION_WINDOW = 10_000

# Seconds to wait for a DROP TABLE of a table we no longer need.
# See `ClickHouse.drop_table_nowait`.
DROP_TABLE_TIMEOUT = 10.0


def iter_file(file: str, *, read_size: int = 2**20) -> Iterator[bytes]:
    with open(file, "rb") as f:
        while True:
            chunk = f.read(read_size)
            if not chunk:
                break
            yield chunk


def measurement_id(measurement_uuid: str, agent_uuid: str) -> str:
    return f"{measurement_uuid}__{agent_uuid}"


def staging_prefix(table: str) -> str:
    return f"{table}__staging_"


@dataclass(frozen=True)
class InsertInto(Query):
    """
    Run a diamond-miner `INSERT INTO <table> SELECT ...` query,
    but insert the rows into another table with the same structure.
    """

    query: Query
    table: str
    into: str

    def statement(self, measurement_id: str, subset=UNIVERSE_SUBSET) -> str:
        statement = self.query.statement(measurement_id, subset)
        target = f"INSERT INTO {self.table}"
        assert statement.count(target) == 1, statement
        return statement.replace(target, f"INSERT INTO {self.into}")


@dataclass(frozen=True)
class ClickHouse:
    settings: CommonSettings
    logger: LoggerAdapter

    @fault_tolerant
    async def call(self, query: str, params: dict | None = None) -> list[dict]:
        async with AsyncClickHouseClient(**self.settings.clickhouse) as client:
            return await client.json(query, params)

    @fault_tolerant
    async def execute(
        self, query: Query, measurement_id_: str, **kwargs: Any
    ) -> list[dict]:
        with ClickHouseClient(**self.settings.clickhouse) as client:
            return query.execute(client, measurement_id_, **kwargs)

    async def create_tables(
        self,
        measurement_uuid: str,
        agent_uuid: str,
        prefix_len_v4: int,
        prefix_len_v6: int,
        *,
        drop: bool = False,
    ) -> None:
        self.logger.info("Creating tables")
        if drop:
            await self.drop_tables(measurement_uuid, agent_uuid)
        await self.execute(
            CreateTables(
                prefix_len_v4=prefix_len_v4,
                prefix_len_v6=prefix_len_v6,
                storage_policy=StoragePolicy(
                    name=self.settings.CLICKHOUSE_STORAGE_POLICY,
                    archive_to=self.settings.CLICKHOUSE_ARCHIVE_VOLUME,
                    archive_on=datetime.utcnow()
                    + self.settings.CLICKHOUSE_ARCHIVE_INTERVAL,
                ),
            ),
            measurement_id(measurement_uuid, agent_uuid),
        )
        # Make the insertion of a results file idempotent (see `insert_csv`).
        # This only changes the table metadata and is a no-op if already set.
        await self.call(
            "ALTER TABLE {table:Identifier} MODIFY SETTING "
            f"non_replicated_deduplication_window = {RESULTS_DEDUPLICATION_WINDOW}",
            params={
                "table": results_table(measurement_id(measurement_uuid, agent_uuid))
            },
        )

    async def drop_tables(self, measurement_uuid: str, agent_uuid: str) -> None:
        self.logger.info("Deleting tables")
        measurement_id_ = measurement_id(measurement_uuid, agent_uuid)
        await self.execute(DropTables(), measurement_id_)
        await self.drop_staging_tables(links_table(measurement_id_))
        await self.drop_staging_tables(prefixes_table(measurement_id_))

    async def drop_table_nowait(self, table: str) -> None:
        """
        Drop a table that we no longer need, without waiting more than
        DROP_TABLE_TIMEOUT seconds and without ever failing.

        In an Atomic database (the default since ClickHouse 20.10), DROP TABLE
        does not take an exclusive lock on a MergeTree table, but it stops the
        background merges of the table and waits for the running ones.
        On a slow disk this can take a long time. The server goes on with the
        DROP after we stop waiting, and if the table is still there it will
        be dropped by the next `drop_staging_tables`.
        """
        try:
            async with AsyncClickHouseClient(
                **self.settings.clickhouse, read_write_timeout=DROP_TABLE_TIMEOUT
            ) as client:
                await client.text(f"DROP TABLE IF EXISTS {table}")
        except Exception as e:
            self.logger.warning("Could not drop %s yet: %s", table, e)

    async def drop_staging_tables(self, table: str) -> None:
        """Drop the staging tables of `table` left by previous attempts."""
        rows = await self.call(
            "SELECT name FROM system.tables "
            "WHERE database = currentDatabase() AND startsWith(name, {prefix:String})",
            params={"prefix": staging_prefix(table)},
        )
        for row in rows:
            await self.drop_table_nowait(row["name"])

    async def replace_table(
        self, table: str, query: Query, measurement_id_: str
    ) -> None:
        """
        Replace all the rows of `table` by the rows inserted by `query`,
        a diamond-miner `INSERT INTO table SELECT ...` query on the results table.

        We do not TRUNCATE the table: TRUNCATE waits for the running merges
        of the table and for an exclusive lock, and fails after 120 s
        (TIMEOUT_EXCEEDED or DEADLOCK_AVOIDED). On a slow disk, merges of
        the links table can take hours. Instead the rows are inserted into
        a new table that is then swapped with `table`. In an Atomic database,
        EXCHANGE TABLES only renames metadata: it waits neither for merges
        nor for the queries running on the tables, and either swaps both
        tables or none. If we fail before the swap, `table` keeps its previous
        rows and the staging table is dropped by the next attempt.
        """
        await self.drop_staging_tables(table)
        staging = f"{staging_prefix(table)}{uuid4().hex[:8]}"
        # NOTE: ClickHouse 22.8 does not support query parameters in these DDL
        # queries. The table names are made by diamond-miner and by us.
        await self.call(f"CREATE TABLE {staging} AS {table}")
        with ClickHouseClient(**self.settings.clickhouse) as client:
            subsets = subsets_for(query, client, measurement_id_)
            # We limit the number of concurrent requests since these queries
            # use a lot of memory (aggregation of the results table).
            InsertInto(query, table, staging).execute_concurrent(
                client,
                measurement_id_,
                subsets=subsets,
                concurrent_requests=8,
            )
        await self.call(f"EXCHANGE TABLES {table} AND {staging}")
        # The staging table now holds the previous rows of `table`.
        await self.drop_table_nowait(staging)

    async def insert_csv(
        self, measurement_uuid: str, agent_uuid: str, csv_filepath: Path
    ) -> None:
        """
        Insert CSV file into table.

        This can be called several times with the same file (e.g. when the worker
        task is retried after a failure): the results table remembers the hashes
        of the last inserted blocks (see `create_tables`) and ignores the blocks
        already inserted. The split of the file and the blocks are the same for
        the same file, and a failed insert keeps only whole blocks.
        """
        split_dir = csv_filepath.with_suffix(".split")
        split_dir.mkdir(exist_ok=True)

        self.logger.info("Split CSV file")
        split_compressed_file(
            str(csv_filepath),
            str(split_dir / "splitted_"),
            self.settings.CLICKHOUSE_PARALLEL_CSV_MAX_LINE,
            max_estimate_lines=10_000,
            skip_lines=1,
        )

        files = list(split_dir.glob("*"))
        self.logger.info("Number of chunks: %s", len(files))

        concurrency = (os.cpu_count() or 2) // 2
        self.logger.info("Number of concurrent processes: %s", concurrency)

        def insert(file):
            with ClickHouseClient(**self.settings.clickhouse) as client:
                table = results_table(measurement_id(measurement_uuid, agent_uuid))
                query = f"INSERT INTO {table} FORMAT CSV"
                try:
                    client.execute(query, data=iter_file(file))
                finally:
                    os.remove(file)

        loop = asyncio.get_running_loop()
        with ThreadPoolExecutor(concurrency) as pool:
            await asyncio.gather(
                *[loop.run_in_executor(pool, insert, file) for file in files]
            )
        await aiofiles.os.rmdir(split_dir)

    @fault_tolerant
    async def insert_links(self, measurement_uuid: str, agent_uuid: str) -> None:
        """Replace the links of the links' table by the links of the results table."""
        measurement_id_ = measurement_id(measurement_uuid, agent_uuid)
        await self.replace_table(
            links_table(measurement_id_), InsertLinks(), measurement_id_
        )

    @fault_tolerant
    async def insert_prefixes(self, measurement_uuid: str, agent_uuid: str) -> None:
        """Replace the invalid prefixes of the prefixes table."""
        measurement_id_ = measurement_id(measurement_uuid, agent_uuid)
        await self.replace_table(
            prefixes_table(measurement_id_), InsertPrefixes(), measurement_id_
        )

    @fault_tolerant
    async def delete_probes(
        self,
        measurement_uuid: str,
        agent_uuid: str,
        round_: int,
        probe_ttl_geq: int,
        probe_ttl_leq: int,
    ) -> None:
        """
        Delete the probe counts of a round (and TTL window) from the probes table,
        if there are any. There are some only if the computation of this round was
        interrupted and is now done again, so the slow ALTER TABLE ... DELETE
        mutation runs only in this case.
        """
        measurement_id_ = measurement_id(measurement_uuid, agent_uuid)
        query = DeleteProbes(
            round_eq=round_, probe_ttl_geq=probe_ttl_geq, probe_ttl_leq=probe_ttl_leq
        )
        rows = await self.call(
            f"SELECT count() AS count FROM {probes_table(measurement_id_)} "
            f"WHERE {query.filters(UNIVERSE_SUBSET)}"
        )
        if int(rows[0]["count"]) > 0:
            self.logger.warning(
                "Deleting %s probe counts of round %s inserted by a previous attempt",
                rows[0]["count"],
                round_,
            )
            await self.execute(query, measurement_id_)
