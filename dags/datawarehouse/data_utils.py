from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import RealDictCursor





table = "yt_api"



def get_conn_cursor():
    hook = PostgresHook(postgres_conn_id="postgres_db_yt_elt", database="elt_db")
    conn = hook.get_conn()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    return conn, cur


def close_conn_cursor(conn,cur):
    cur.close()
    conn.close()



def create_schema(schema):

    conn, cur = get_conn_cursor()

    schema_sql = f"CREATE SCHEMA IF NOT EXISTS {schema};"

    cur.execute(schema_sql)

    conn.commit()

    close_conn_cursor(conn, cur)

def create_table(schema):

    conn, cur = get_conn_cursor()

# שורה זמנית שתמחק את הטבלה הישנה עם העמודה השגויה
    #cur.execute(f"DROP TABLE IF EXISTS {schema}.{table} CASCADE;")

    if schema =='staging':
        table_sql = f"""
            CREATE TABLE IF NOT EXISTS {schema}.{table} (
                "Video_ID" VARCHAR(11) PRIMARY KEY NOT NULL,
                "Video_Title" TEXT NOT NULL,
                "Upload_Date" TIMESTAMP NOT NULL,
                "Duration" VARCHAR(20) NOT NULL,
                "Video_Views" BIGINT,
                "Likes_Count" BIGINT,
                "Comments_Count" BIGINT
             );
        """
    else:
        table_sql = f"""
                    CREATE TABLE IF NOT EXISTS {schema}.{table} (
                        "Video_ID" VARCHAR(11) PRIMARY KEY NOT NULL,
                        "Video_Title" TEXT NOT NULL,
                        "Upload_Date" TIMESTAMP NOT NULL,
                        "Duration" INTERVAL NOT NULL,
                        "Video_Type" VARCHAR(10) NOT NULL, 
                        "Video_Views" BIGINT,
                        "Likes_Count" BIGINT,
                        "Comments_Count" BIGINT
                  );
                """


    cur.execute(table_sql)

    # CREATE TABLE IF NOT EXISTS never changes a table that already exists,
    # so tables created while these columns were INT are upgraded here.
    upgrade_count_columns(cur, schema)
    if schema == 'core':
        upgrade_duration_column(cur, schema)

    conn.commit()
    
    close_conn_cursor(conn, cur)


COUNT_COLUMNS = ("Video_Views", "Likes_Count", "Comments_Count")


def upgrade_count_columns(cur, schema):
    """Convert any count column still stored as INT to BIGINT.

    INT tops out at 2,147,483,647, which the channel's biggest videos are approaching.
    Safe to run on every load: once the columns are BIGINT it finds nothing to change.
    """
    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s
          AND table_name = %s
          AND column_name = ANY(%s)
          AND data_type = 'integer';
        """,
        (schema, table, list(COUNT_COLUMNS)),
    )
    int_columns = [row["column_name"] for row in cur.fetchall()]

    if int_columns:
        alter_clauses = ", ".join(f'ALTER COLUMN "{col}" TYPE BIGINT' for col in int_columns)
        cur.execute(f"ALTER TABLE {schema}.{table} {alter_clauses};")


def upgrade_duration_column(cur, schema):
    """Convert core "Duration" from TIME to INTERVAL, and repair videos of 24 hours or more.

    TIME is a time of day, so it wraps at 24 hours: a video of 1 day and 2 seconds was
    stored as 00:00:02. INTERVAL holds any length. The daily update never rewrites
    Duration, so the wrapped rows are recomputed here from staging's ISO-8601 text
    (Postgres reads 'P1DT2S' as an interval). Runs once: after that the column is INTERVAL.
    """
    cur.execute(
        """
        SELECT data_type
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s AND column_name = 'Duration';
        """,
        (schema, table),
    )
    row = cur.fetchone()
    if not row or row["data_type"] != "time without time zone":
        return

    cur.execute(
        f"""ALTER TABLE {schema}.{table}
            ALTER COLUMN "Duration" TYPE INTERVAL USING "Duration" - TIME '00:00:00';"""
    )
    cur.execute(
        f"""
        UPDATE {schema}.{table} c
        SET "Duration" = s."Duration"::INTERVAL
        FROM staging.{table} s
        WHERE s."Video_ID" = c."Video_ID"
          AND c."Duration" <> s."Duration"::INTERVAL;
        """
    )


# A load may remove at most this share of the rows already in the table (but never fewer
# than MIN_DELETE_ALLOWANCE rows, so small tables can still drop a video or two).
MAX_DELETE_FRACTION = 0.05
MIN_DELETE_ALLOWANCE = 5


def ids_to_delete_or_fail(schema, table_ids, new_ids):
    """Return the IDs to delete, or raise if the incoming data looks incomplete.

    The load deletes every ID that is in the table but missing from the new data. An empty
    or partial pull (API quota problem, temporary YouTube glitch) would otherwise wipe the
    table while the run still looks green. Call this BEFORE changing anything, so a bad
    pull leaves the table exactly as it was.
    """
    table_ids = set(table_ids)
    new_ids = set(new_ids)

    if not new_ids:
        raise ValueError(
            f"{schema}: the incoming data has no videos. Refusing to load, "
            f"because it would delete all {len(table_ids)} rows."
        )

    ids_to_delete = table_ids - new_ids
    allowed = max(MIN_DELETE_ALLOWANCE, int(len(table_ids) * MAX_DELETE_FRACTION))

    if len(ids_to_delete) > allowed:
        raise ValueError(
            f"{schema}: this load would delete {len(ids_to_delete)} of {len(table_ids)} rows "
            f"(limit {allowed}). The incoming data looks incomplete, so nothing was changed."
        )

    return ids_to_delete


def get_video_ids(cur, schema):

    cur.execute(f"""SELECT "Video_ID" FROM {schema}.{table};""")
    ids = cur.fetchall()

    video_ids = [row['Video_ID'] for row in ids]

    return video_ids







    




