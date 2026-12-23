"""Guardrail de SQL: só um SELECT, só nos schemas liberados, sempre com LIMIT."""

from __future__ import annotations

import pytest

from radar.guardrails.sql import SafeSQL, UnsafeSQL, validate_sql


def check(sql: str) -> SafeSQL:
    return validate_sql(sql, allowed_schemas=["gold", "silver"], row_limit=500)


@pytest.mark.parametrize(
    "sql",
    [
        "DROP TABLE gold.x",
        "DELETE FROM gold.x",
        "INSERT INTO gold.x VALUES (1)",
        "CREATE TABLE t AS SELECT 1",
        "COPY gold.x TO 'f.csv'",
        "ATTACH 'x.db'",
        "CALL f()",
        "PRAGMA x",
    ],
)
def test_rejects_non_select(sql):
    with pytest.raises(UnsafeSQL):
        validate_sql(sql, allowed_schemas=["gold"], row_limit=500)


def test_rejects_stacked_and_commented_statements():
    for sql in [
        "SELECT 1; DROP TABLE gold.x",
        "SELECT 1 /* ; */; DELETE FROM gold.x",
        "WITH a AS (SELECT 1) SELECT * FROM a; DROP TABLE gold.x",
    ]:
        with pytest.raises(UnsafeSQL) as err:
            validate_sql(sql, allowed_schemas=["gold"], row_limit=500)
        assert "um statement" in err.value.reason


@pytest.mark.parametrize(
    "sql",
    [
        "WITH a AS (DELETE FROM gold.x) SELECT * FROM a",
        "SELECT * INTO gold.y FROM gold.x",
    ],
)
def test_rejects_writes_nested_in_select(sql):
    with pytest.raises(UnsafeSQL):
        check(sql)


@pytest.mark.parametrize("sql", ["", "-- só comentário", "SELECT FROM WHERE", "SELECT 'abc"])
def test_rejects_empty_or_invalid_sql_with_reason(sql):
    with pytest.raises(UnsafeSQL) as err:
        check(sql)
    assert err.value.reason and str(err.value) == err.value.reason


def test_accepts_trailing_semicolon_and_drops_comments():
    assert check("SELECT a FROM gold.x; -- fim").sql == "SELECT a FROM gold.x LIMIT 500"


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM bronze.x",
        "SELECT * FROM information_schema.tables",
        "SELECT * FROM radar.information_schema.tables",
        "SELECT * FROM radar.bronze.x",
        "SELECT * FROM gold.x.bronze.y",
        "SELECT * FROM x",
        "SELECT * FROM gold.x WHERE a IN (SELECT a FROM bronze.y)",
        "SELECT * FROM gold.x UNION ALL SELECT * FROM bronze.y",
        "WITH a AS (SELECT * FROM bronze.y) SELECT * FROM a",
    ],
)
def test_rejects_schema_outside_allowlist(sql):
    with pytest.raises(UnsafeSQL):
        check(sql)


def test_schema_match_ignores_case_and_accepts_catalog():
    safe = check("SELECT * FROM radar.GOLD.x JOIN silver.y USING (id)")
    assert safe.tables == ["radar.GOLD.x", "silver.y"]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM read_csv('/etc/passwd')",
        "SELECT * FROM read_json_auto('x.json')",
        "SELECT * FROM read_files('/Volumes/radar/landing')",
        "SELECT * FROM TABLE(read_files('/Volumes/radar/landing'))",
        "SELECT * FROM parquet.`/Volumes/radar/landing`",
        "SELECT * FROM 'f.csv'",
    ],
)
def test_rejects_file_table_functions(sql):
    with pytest.raises(UnsafeSQL):
        check(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM IDENTIFIER('bronze.x')",
        "SELECT * FROM table_changes('bronze.x', 1)",
        "SELECT * FROM gold.f(1)",
        "SELECT bronze.f(1)",
        "SELECT secret('radar', 'token')",
        "SELECT try_secret('radar', 'token')",
        "SELECT `reflect`('java.lang.System', 'getenv')",
        "SELECT java_method('java.lang.System', 'getenv')",
        "SELECT http_request(conn => 'c', method => 'GET', path => '/')",
        "SELECT ai_query('modelo', a) FROM gold.x",
    ],
)
def test_rejects_functions_that_escape_the_allowlist(sql):
    with pytest.raises(UnsafeSQL):
        check(sql)


def test_common_functions_allowed():
    safe = check(
        "SELECT date_trunc('month', d), try_divide(sum(a), count(*)), e.c "
        "FROM gold.x LATERAL VIEW explode(arr) e AS c GROUP BY ALL"
    )
    assert safe.tables == ["gold.x"]
    assert check("SELECT * FROM range(10)").tables == []


def test_adds_limit_when_missing():
    safe = validate_sql("select * from gold.x", allowed_schemas=["gold"], row_limit=500)
    assert safe.sql.upper().endswith("LIMIT 500")
    assert safe.limited is True


@pytest.mark.parametrize(
    "limit",
    [
        "LIMIT 10000",
        "LIMIT ALL",
        "LIMIT 10 + 10000",
        "LIMIT 5 PERCENT",
        "FETCH FIRST 900 ROWS ONLY",
        "FETCH FIRST 10 ROWS WITH TIES",
    ],
)
def test_caps_larger_limit(limit):
    safe = check(f"SELECT * FROM gold.x {limit}")
    assert safe.sql == "SELECT * FROM gold.x LIMIT 500"
    assert safe.limited is True


@pytest.mark.parametrize("limit", ["LIMIT 10", "FETCH FIRST 10 ROWS ONLY"])
def test_keeps_smaller_limit(limit):
    safe = check(f"SELECT * FROM gold.x {limit}")
    assert safe.sql == "SELECT * FROM gold.x LIMIT 10"
    assert safe.limited is False


def test_inner_limit_does_not_replace_outer_limit():
    assert check("(SELECT * FROM gold.x LIMIT 10000)").sql.endswith(") LIMIT 500")
    assert check("SELECT * FROM (SELECT * FROM gold.x LIMIT 10)").sql.endswith(") LIMIT 500")


def test_cte_and_union_allowed():
    safe = check(
        "WITH a AS (SELECT id FROM gold.x) SELECT id FROM a UNION ALL SELECT id FROM silver.y"
    )
    assert safe.tables == ["gold.x", "silver.y"]
    assert safe.sql.endswith("LIMIT 500")


def test_cte_names_not_treated_as_tables():
    safe = check(
        "WITH a AS (SELECT * FROM gold.x), b AS (SELECT * FROM A) "
        "SELECT * FROM b WHERE id IN (SELECT id FROM a)"
    )
    assert safe.tables == ["gold.x"]
    recursive = "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r) SELECT * FROM r"
    assert check(recursive).tables == []


@pytest.mark.parametrize(
    "sql",
    [
        "WITH x AS (SELECT 1) SELECT * FROM bronze.x",
        "WITH x AS (SELECT * FROM x) SELECT * FROM x",
        "WITH a AS (SELECT * FROM b), b AS (SELECT 1) SELECT * FROM a",
        "SELECT * FROM (WITH x AS (SELECT 1) SELECT * FROM x) CROSS JOIN x",
    ],
)
def test_cte_name_does_not_hide_real_table(sql):
    with pytest.raises(UnsafeSQL):
        check(sql)
