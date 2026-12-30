"""
upsert df vào postgres
"""

from itertools import chain

from src.common import config

def upsert_sql(table, cols, key, touch_updated_at = True):
    """
    Tạo câu SQL upsert

    """

    sets = [f"{c} = EXCLUDED.{c}" for c in cols if c not in key]
    if touch_updated_at:
        sets.append("updated_at = now()")
    action = "DO UPDATE SET " + ", ".join(sets) if sets else "DO NOTHING"
    return (f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s "
            f"ON CONFLICT ({', '.join(key)}) {action}")

def write_rows(rows, sql, conn_args, page_size):
    rows = iter(rows)
    first = next(rows, None)
    if first is None:
        return
    import psycopg2
    from psycopg2.extras import execute_values

    conn = psycopg2.connect(**conn_args)
    try:
        with conn, conn.cursor() as cur:
            buf = []
            for row in chain((first,), rows):
                buf.append(tuple(row))
                if len(buf) >= page_size:
                    execute_values(cur, sql, buf, page_size=page_size)
                    buf = []
            if buf:
                execute_values(cur, sql, buf, page_size=page_size)
    finally:
        conn.close()


def upsert(df, table, key, touch_updated_at=True, page_size=1000, stateful=False):
    """Small batches use one bounded driver write; large batches stay distributed."""
    sql = upsert_sql(table, df.columns, key, touch_updated_at)
    conn_args = dict(host=config.PG_HOST, port=config.PG_PORT, dbname=config.PG_DB,
                     user=config.PG_USER, password=config.PG_PASSWORD)

    def write_part(rows):
        write_rows(rows, sql, conn_args, page_size)

    def distributed():
        df.coalesce(config.PG_WRITE_PARTITIONS).foreachPartition(write_part)

    limit = config.PG_DRIVER_MAX_ROWS
    if limit <= 0:
        distributed()
    elif stateful:
        # Fully consume/materialize stateful output BEFORE any collect/limit.
        was_cached = df.is_cached
        if not was_cached:
            df.persist()
        try:
            count = df.count()
            if count <= limit:
                write_part(df.collect())
            else:
                distributed()
        finally:
            if not was_cached:
                df.unpersist()
    else:
        rows = df.limit(limit + 1).collect()
        if len(rows) <= limit:
            write_part(rows)
        else:
            distributed()


