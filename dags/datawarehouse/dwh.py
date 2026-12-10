from datawarehouse.data_utils import get_conn_cursor, close_conn_cursor, create_schema, create_table, get_video_ids, ids_to_delete_or_fail
from datawarehouse.data_loading import load_data
from datawarehouse.data_modification import insert_rows, update_rows, delete_rows
from datawarehouse.data_transformation import transform_data

import logging
from airflow.decorators import task

logger = logging.getLogger(__name__)
table = "yt_api"

@task
def staging_table():

    schema = 'staging'

    conn,cur = None, None

    try:

        conn, cur = get_conn_cursor()

        YT_data = load_data()

        create_schema(schema)
        create_table(schema)

        table_ids = get_video_ids(cur,schema)

        ids_in_json = {row['video_id'] for row in YT_data}

        # Stops the run before anything changes if the file is empty or far smaller than the table
        ids_to_delete = ids_to_delete_or_fail(schema, table_ids, ids_in_json)

        for row in YT_data:

            if len(table_ids) == 0:
                insert_rows(cur,conn,schema,row)

            else:
                if row['video_id'] in table_ids:
                    update_rows(cur,conn,schema,row)
                else:
                    insert_rows(cur,conn,schema,row)

        if ids_to_delete:
            delete_rows(cur,conn,schema,ids_to_delete)

        logger.info(f"{schema} table update completed")

    except Exception as e:
        logger.error(f"An error occurred during the update of {schema} table: {e}")
        raise e

    finally:
        if conn and cur: 
            close_conn_cursor(conn, cur)


@task
def core_table():

    schema = 'core'

    conn, cur = None, None

    try:
    
        conn, cur = get_conn_cursor()
    
        create_schema(schema)
        create_table(schema)
    
        table_ids = get_video_ids(cur,schema)

        cur.execute(f"SELECT * FROM staging.{table};")
        rows = cur.fetchall()

        current_video_ids = {row["Video_ID"] for row in rows}

        # Stops the run before anything changes if staging is empty or far smaller than core
        ids_to_delete = ids_to_delete_or_fail(schema, table_ids, current_video_ids)

        for row in rows:

            if len(table_ids) == 0:
                transformed_row = transform_data(row)
                insert_rows(cur, conn, schema, transformed_row)

            else:
                transformed_row = transform_data(row)

                if transformed_row["Video_ID"] in table_ids:
                    update_rows(cur,conn,schema, transformed_row)

                else:
                    insert_rows(cur, conn, schema, transformed_row)

        if ids_to_delete:
            delete_rows(cur,conn,schema,ids_to_delete)

        logger.info(f"{schema} table update completed")
        
    except Exception as e:
        logger.error(f"An error occurred during the update of {schema} table: {e}")
        # Log any exception that occur
        raise e

    finally:
            # Ensure the connection and cursor are closed
            if conn and cur: 
                close_conn_cursor(conn, cur)


             


    



         





