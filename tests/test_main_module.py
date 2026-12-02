"""`python -m llm_memedescriber`: user-management commands go to the CLI, anything else starts the app."""
import runpy

import pytest

from llm_memedescriber import cli, main as main_module


def run_package(monkeypatch, *args):
    monkeypatch.setattr("sys.argv", ["llm_memedescriber", *args])
    return runpy.run_module("llm_memedescriber.__main__", run_name="__main__")


@pytest.mark.parametrize("command", ["create-user", "list-users", "delete-user"])
def test_cli_commands_are_dispatched_to_the_cli_and_exit_cleanly(monkeypatch, command):
    ran = []
    monkeypatch.setattr(cli, "main", lambda: ran.append(cli.sys.argv[1]))
    monkeypatch.setattr(main_module, "main", lambda: pytest.fail("the app must not start for a CLI command"))

    with pytest.raises(SystemExit) as exit_info:
        run_package(monkeypatch, command)

    assert exit_info.value.code == 0
    assert ran == [command]


@pytest.mark.parametrize("args", [(), ("serve",), ("--help",)])
def test_anything_else_starts_the_app(monkeypatch, args):
    started = []
    monkeypatch.setattr(main_module, "main", lambda: started.append(True))
    monkeypatch.setattr(cli, "main", lambda: pytest.fail("not a CLI command"))

    run_package(monkeypatch, *args)

    assert started == [True]
