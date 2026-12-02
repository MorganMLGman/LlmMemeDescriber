"""audit() takes a second pooled connection, so no route may call it while its own session is still open."""
import ast
from pathlib import Path

ROUTES = Path(__file__).resolve().parent.parent / "llm_memedescriber" / "routes"


def calls_audit_inside_open_session(source: str):
    """Line numbers of audit(...) calls lexically inside a `with session_scope(...)` block."""
    hits = []

    def walk(node, in_session):
        for child in ast.iter_child_nodes(node):
            opens = isinstance(child, ast.With) and any(
                isinstance(item.context_expr, ast.Call) and getattr(item.context_expr.func, "id", "") == "session_scope"
                for item in child.items)
            if isinstance(child, ast.Call) and getattr(child.func, "id", "") == "audit" and in_session:
                hits.append(child.lineno)
            walk(child, in_session or opens)
    walk(ast.parse(source), False)
    return hits


def test_the_checker_finds_a_nested_audit():
    nested = "def f(engine):\n    with session_scope(engine) as s:\n        audit(engine, None, 'X')\n"
    fine = "def f(engine):\n    with session_scope(engine) as s:\n        pass\n    audit(engine, None, 'X')\n"

    assert calls_audit_inside_open_session(nested) == [3]
    assert calls_audit_inside_open_session(fine) == []


def test_no_route_audits_while_its_session_is_open():
    offenders = {path.name: lines for path in sorted(ROUTES.glob("*.py"))
                 if (lines := calls_audit_inside_open_session(path.read_text()))}

    assert offenders == {}
