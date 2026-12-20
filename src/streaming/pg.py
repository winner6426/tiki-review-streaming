"""
upsert df vào postgres
"""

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

def upsert(df, table, key, touch_updated_at = True, page_size = 1000): 
    """
    Ghi df vào bảng tbale. key: list các PK của table.
    """

    sql = upsert_sql(table, df.columns, key, touch_updated_at) 
    conn_args = dict(host = config.PG_HOST, port = config.PG_PORT, dbname = config.PG_DB,
                     user = config.PG_USER, password = config.PG_PASSWORD) 

    def write_part(rows): 
        """
        Chạy trên execuotrr, mỗi partition của df gọi 1 lần. 
        rows: iterator các row của partition đó
        """

        import psycopg2
        from psycopg2.extras import execute_values 
        conn = psycopg2.connect(**conn_args) 
        try: 
            with conn, conn.cursor() as cur: 
                buf = [] 
                for r in rows: 
                    buf.append(tuple(r)) 
                    if len(buf) >= page_size: 
                        execute_values(cur, sql, buf, page_size = page_size) 
                        buf = [] 
                if buf: 
                    execute_values(cur, sql, buf, page_size = page_size) 
        finally: 
            conn.close() 

    df.foreachPartition(write_part) 

    