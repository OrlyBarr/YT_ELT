def test_api_key(api_key):
    assert api_key == "MOCK_KEY1234"


def test_channel_handle(channel_handle):
    assert channel_handle == "MRCHEESE"

def test_postgres_conn(mock_postgres_conn_vars):
    conn = mock_postgres_conn_vars
    assert conn.login == "mock_username"
    assert conn.password == "mock_password"
    assert conn.host == "mock_host"
    assert conn.port == 1234
    assert conn.schema == "mock_db_name"



def test_dags_integrity(dagbag):
    # 1.
    assert dagbag.import_errors == {}, f"Import errors found: {dagbag.import_errors}"
    print("===========")
    print(dagbag.import_errors)

    # 2.
    expected_dag_ids = ["produce_json", "update_db", "data_quality"]
    loaded_dag_ids = list(dagbag.dags.keys())
    print("===========")
    print(dagbag.dags.keys())

    for dag_id in expected_dag_ids:
        assert dag_id in loaded_dag_ids, f"DAG{dag_id} is missing."

    # 3.
    assert dagbag.size() == 3
    print("===========")
    print(dagbag.size())

    # 4.
    expected_task_count = {
        "produce_json": 5,
        "update_db": 3,
        "data_quality": 3,
    }
    print("===========")
    for dag_id, dag in dagbag.dags.items():
        expected_count = expected_task_count[dag_id]
        actual_count = len(dag.tasks)
        assert(
            expected_count == actual_count
        ), f"DAG {dag_id} has {actual_count} tasks, expected {expected_count}."
        print(dag_id, len(dag.tasks))


def test_dag_limits_and_retries(dagbag):
    from datetime import timedelta

    for dag_id, dag in dagbag.dags.items():
        # These two only work on the DAG itself, not in default_args
        assert dag.max_active_runs == 1, dag_id
        assert dag.dagrun_timeout == timedelta(hours=1), dag_id

        for task in dag.tasks:
            # A failed Soda check is bad data, not a temporary error, so it is not retried
            expected_retries = 0 if task.task_id.startswith("soda_test_") else 3
            assert task.retries == expected_retries, task.task_id


# --- Guard against empty or partial pulls (ids_to_delete_or_fail) ---

def test_delete_guard_rejects_empty_pull():
    from datawarehouse.data_utils import ids_to_delete_or_fail
    import pytest

    table_ids = [f"id{i}" for i in range(1000)]
    with pytest.raises(ValueError, match="no videos"):
        ids_to_delete_or_fail("staging", table_ids, [])


def test_delete_guard_rejects_partial_pull():
    from datawarehouse.data_utils import ids_to_delete_or_fail
    import pytest

    table_ids = [f"id{i}" for i in range(1000)]
    half = table_ids[:500]
    with pytest.raises(ValueError, match="would delete 500 of 1000"):
        ids_to_delete_or_fail("core", table_ids, half)


def test_delete_guard_allows_normal_changes():
    from datawarehouse.data_utils import ids_to_delete_or_fail

    table_ids = [f"id{i}" for i in range(1000)]
    # 3 videos removed on YouTube and 2 new ones: well inside the limit
    new_ids = table_ids[3:] + ["new1", "new2"]
    assert ids_to_delete_or_fail("staging", table_ids, new_ids) == {"id0", "id1", "id2"}


def test_delete_guard_allows_first_load_into_empty_table():
    from datawarehouse.data_utils import ids_to_delete_or_fail

    assert ids_to_delete_or_fail("staging", [], ["a", "b"]) == set()


def test_delete_guard_allows_small_tables_to_drop_a_few_rows():
    from datawarehouse.data_utils import ids_to_delete_or_fail

    # 5% of 20 rows is 1, but the minimum allowance of 5 still lets a small table lose a video
    table_ids = [f"id{i}" for i in range(20)]
    assert ids_to_delete_or_fail("core", table_ids, table_ids[2:]) == {"id0", "id1"}
