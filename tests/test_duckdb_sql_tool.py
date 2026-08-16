from ai.tools.duckdb_sql_tool import DuckDBSQLTool, enforce_limit


def test_sql_tool_blocks_destructive_sql():
    tool = DuckDBSQLTool(max_rows=10)
    result = tool.execute("DROP TABLE flights")
    assert result.error
    assert "Only SELECT" in result.error or "blocked" in result.error


def test_sql_tool_adds_limit():
    sql = enforce_limit("SELECT * FROM flights", 5)
    assert "LIMIT 5" in sql


def test_sql_tool_can_run_simple_select():
    tool = DuckDBSQLTool(max_rows=10)
    tool.register_rows("flights", [{"airport": "EGLL", "n": 2}, {"airport": "EDDF", "n": 1}])
    result = tool.execute("SELECT airport, n FROM flights ORDER BY n DESC")
    assert not result.error
    assert result.rows[0]["airport"] == "EGLL"
