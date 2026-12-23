"""Guardrail de SQL: todo SQL vindo de agente passa por aqui antes de ser executado.

Aceita um único SELECT (ou WITH/UNION) sobre os schemas liberados e devolve o SQL regerado a
partir da árvore, sem comentários e com LIMIT. Execute sempre `SafeSQL.sql`, nunca o original.
"""

from __future__ import annotations

import re
from collections.abc import Iterable

import sqlglot
from pydantic import BaseModel
from sqlglot import exp
from sqlglot.errors import SqlglotError

_QUERY = (exp.Select, exp.SetOperation, exp.Subquery)
_WRITE = (
    exp.Insert,
    exp.Update,
    exp.Delete,
    exp.Merge,
    exp.Create,
    exp.Drop,
    exp.Alter,
    exp.Copy,
    exp.Into,
    exp.Command,
)

# Função no lugar de tabela pode ler arquivo ou contornar a lista de schemas: só estas passam.
_TABLE_FUNCTIONS = {"range", "explode", "explode_outer", "posexplode", "inline", "stack"}

# Funções escalares que leem arquivo ou segredo, chamam a rede, a JVM ou um modelo pago.
_BLOCKED_FUNCTIONS = re.compile(
    r"read_\w+|(try_)?secret|(try_)?reflect|java_method|http_request|remote_query|ai_\w+"
    r"|identifier",
    re.IGNORECASE,
)


class UnsafeSQL(ValueError):
    """SQL recusado; `reason` explica o motivo em pt-BR, para o agente se corrigir."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class SafeSQL(BaseModel):
    sql: str
    tables: list[str]
    limited: bool  # True quando o LIMIT foi acrescentado ou reduzido


def validate_sql(
    sql: str,
    *,
    allowed_schemas: Iterable[str],
    row_limit: int,
    dialect: str = "databricks",
) -> SafeSQL:
    root = _parse_single_query(sql, dialect)
    _check_functions(root)
    tables = _check_tables(root, {schema.lower() for schema in allowed_schemas})
    limited = _cap_limit(root, row_limit)
    return SafeSQL(sql=root.sql(dialect=dialect, comments=False), tables=tables, limited=limited)


def _parse_single_query(sql: str, dialect: str) -> exp.Expression:
    try:
        parsed = sqlglot.parse(sql, read=dialect)
    except SqlglotError as err:
        raise UnsafeSQL(f"SQL inválido: {err}") from err
    # Um comentário depois do `;` final vira um nó Semicolon, que não executa nada.
    statements = [s for s in parsed if s is not None and not isinstance(s, exp.Semicolon)]
    if len(statements) != 1:
        raise UnsafeSQL(f"envie exatamente um statement; recebi {len(statements)}")
    root = statements[0]
    if not isinstance(root, _QUERY) or root.find(*_WRITE):
        raise UnsafeSQL("só SELECT é permitido")
    return root


def _function_name(func: exp.Func) -> str:
    return func.name if isinstance(func, exp.Anonymous) else func.sql_name()


def _check_functions(root: exp.Expression) -> None:
    for func in root.find_all(exp.Func):
        name = _function_name(func)
        # Função qualificada (schema.f) é UDF e pode ler tabelas fora da lista.
        if _BLOCKED_FUNCTIONS.fullmatch(name) or isinstance(func.parent, exp.Dot):
            raise UnsafeSQL(f"função não permitida: {name.lower()}")


def _check_tables(root: exp.Expression, allowed: set[str]) -> list[str]:
    found: dict[str, None] = {}
    for table in root.find_all(exp.Table):
        source = table.this
        if isinstance(source, exp.Func):
            name = _function_name(source).lower()
            if table.db or name not in _TABLE_FUNCTIONS:
                raise UnsafeSQL(f"função de tabela não permitida: {name}")
            continue
        if not table.db and _is_cte_reference(table):
            continue
        full_name = ".".join(part.name for part in table.parts)
        if not isinstance(source, exp.Identifier) or table.db.lower() not in allowed:
            raise UnsafeSQL(
                f"tabela fora dos schemas permitidos ({', '.join(sorted(allowed))}): {full_name}"
            )
        found[full_name] = None
    return sorted(found)


def _is_cte_reference(table: exp.Table) -> bool:
    """O nome é de uma CTE visível neste ponto? Fora do alcance dela, seria uma tabela real."""
    name = table.name.lower()
    inside: exp.CTE | None = None  # CTE em cujo corpo a tabela está, ao subir na árvore
    node = table.parent
    while node is not None:
        if isinstance(node, exp.CTE):
            inside = node
        elif not isinstance(node, exp.With):
            with_ = node.args.get("with_")
            if with_ is not None and name in _visible_ctes(with_, inside):
                return True
            inside = None
        node = node.parent
    return False


def _visible_ctes(with_: exp.With, inside: exp.CTE | None) -> set[str]:
    """Dentro de uma CTE só se veem as anteriores (e ela mesma, se o WITH for recursivo)."""
    names: set[str] = set()
    for cte in with_.expressions:
        name = cte.alias.lower()
        if cte is inside:
            return names | {name} if with_.recursive else names
        names.add(name)
    return names


def _cap_limit(root: exp.Expression, row_limit: int) -> bool:
    requested = _requested_limit(root.args.get("limit"))
    keep = requested is not None and requested <= row_limit
    value = requested if keep else row_limit
    root.set("limit", exp.Limit(expression=exp.Literal.number(value)))
    return not keep


def _requested_limit(limit: exp.Expression | None) -> int | None:
    """Valor do LIMIT/FETCH inteiro literal; None se ausente, ALL, conta, % ou WITH TIES."""
    if limit is None:
        return None
    options = limit.args.get("limit_options")
    if options is not None and (options.args.get("percent") or options.args.get("with_ties")):
        return None
    value = limit.args.get("count" if isinstance(limit, exp.Fetch) else "expression")
    return int(value.this) if isinstance(value, exp.Literal) and value.is_int else None
