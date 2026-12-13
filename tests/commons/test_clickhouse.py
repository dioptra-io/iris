from uuid import uuid4

import pytest
from diamond_miner.queries import links_table
from pych_client.exceptions import ClickHouseException

from iris.commons.clickhouse import measurement_id, staging_prefix
from iris.commons.test import compress_file


async def test_call(clickhouse):
    rows = await clickhouse.call("SELECT 1 AS one")
    assert rows == [{"one": 1}]


async def test_call_error(clickhouse):
    with pytest.raises(ClickHouseException, match="Missing columns"):
        await clickhouse.call("SELECT invalid")


async def test_insert_results(clickhouse, tmp_path):
    measurement_uuid = str(uuid4())
    agent_uuid = str(uuid4())

    results_file = tmp_path / "results.csv"
    results_file.write_text(
        """capture_timestamp,probe_protocol,probe_src_addr,probe_dst_addr,probe_src_port,probe_dst_port,probe_ttl,quoted_ttl,reply_src_addr,reply_protocol,reply_icmp_type,reply_icmp_code,reply_ttl,reply_size,reply_mpls_labels,rtt,round
1640006077,1,::ffff:172.17.0.2,::ffff:62.40.124.69,24000,0,1,1,::ffff:172.17.0.1,1,11,0,64,59,"[]",1,1
1640006077,1,::ffff:172.17.0.2,::,24000,0,64,0,::ffff:62.40.124.69,1,0,0,254,94,"[]",28524,1
1640006077,1,::ffff:172.17.0.2,::,24000,0,5,0,::ffff:62.40.124.69,1,0,0,254,35,"[]",28524,1
"""
    )
    results_file = compress_file(results_file)

    assert (
        await clickhouse.create_tables(measurement_uuid, agent_uuid, 24, 64, drop=True)
        is None
    )
    assert (
        await clickhouse.insert_csv(measurement_uuid, agent_uuid, results_file) is None
    )
    assert await clickhouse.insert_prefixes(measurement_uuid, agent_uuid) is None
    assert await clickhouse.insert_links(measurement_uuid, agent_uuid) is None


async def test_insert_results_invalid(clickhouse, tmp_path):
    measurement_uuid = str(uuid4())
    agent_uuid = str(uuid4())

    results_file = tmp_path / "results.csv"
    results_file.write_text("zzz\nzzz")
    results_file = compress_file(results_file)

    assert (
        await clickhouse.create_tables(measurement_uuid, agent_uuid, 24, 64, drop=True)
        is None
    )
    with pytest.raises(ClickHouseException):
        await clickhouse.insert_csv(measurement_uuid, agent_uuid, results_file)


async def count_rows(clickhouse, table):
    rows = await clickhouse.call(f"SELECT count() AS count FROM {table}")
    return int(rows[0]["count"])


async def test_insert_links_drops_leftover_staging_table(clickhouse, tmp_path):
    # A previous attempt failed before the swap of the links table.
    measurement_uuid = str(uuid4())
    agent_uuid = str(uuid4())
    table = links_table(measurement_id(measurement_uuid, agent_uuid))
    await clickhouse.create_tables(measurement_uuid, agent_uuid, 24, 64, drop=True)
    leftover = f"{staging_prefix(table)}leftover"
    await clickhouse.call(f"CREATE TABLE {leftover} AS {table}")
    await clickhouse.call(
        f"INSERT INTO {leftover} (probe_protocol, near_ttl) VALUES (1, 1)"
    )
    await clickhouse.insert_links(measurement_uuid, agent_uuid)
    assert await count_rows(clickhouse, table) == 0
    rows = await clickhouse.call(
        "SELECT name FROM system.tables WHERE database = currentDatabase() "
        "AND name = {name:String}",
        params={"name": leftover},
    )
    assert rows == []
