"""Basic-auth user management CLI on a real database; only the interactive prompts are replaced."""
import datetime

import pytest
from sqlmodel import Session, select

from llm_memedescriber import cli, config
from llm_memedescriber.auth import get_password_hasher
from llm_memedescriber.db import create_db_engine
from llm_memedescriber.models import BasicAuthUser


@pytest.fixture
def database_url(monkeypatch, make_database):
    """Basic-auth settings on a fresh migrated database; returns the database URL."""
    url = make_database()
    for name in ("PUBLIC_MODE", "OIDC_ENABLED"):
        monkeypatch.delenv(name, raising=False)
    for name, value in {"BASIC_AUTH": "true", "JWT_SECRET": "j", "CSRF_SECRET": "c", "DATABASE_URL": url}.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(config, "_settings_cache", None)
    return url


@pytest.fixture
def users(database_url):
    """`users()` -> {username: BasicAuthUser} currently in the database."""
    engine = create_db_engine(database_url)

    def read():
        with Session(engine) as session:
            return {u.username: u for u in session.exec(select(BasicAuthUser)).all()}
    yield read
    engine.dispose()


@pytest.fixture
def add_user(database_url):
    engine = create_db_engine(database_url)

    def add(username, **fields):
        with Session(engine) as session:
            session.add(BasicAuthUser(username=username, password_hash="x", **fields))
            session.commit()
    yield add
    engine.dispose()


def answer(monkeypatch, inputs=(), passwords=()):
    """Feed input() and getpass(); an `EOFError` entry simulates a non-interactive terminal."""
    def feeder(values):
        queue = list(values)

        def read(prompt=""):
            value = queue.pop(0)
            if isinstance(value, EOFError):
                raise value
            return value
        return read
    monkeypatch.setattr("builtins.input", feeder(inputs))
    monkeypatch.setattr(cli.getpass, "getpass", feeder(passwords))


def run_exiting(function, expected_code):
    with pytest.raises(SystemExit) as exit_info:
        function()
    assert exit_info.value.code == expected_code


@pytest.fixture
def public_mode(monkeypatch, database_url):
    monkeypatch.delenv("BASIC_AUTH")
    monkeypatch.setenv("PUBLIC_MODE", "true")
    monkeypatch.setattr(config, "_settings_cache", None)


# --- create-user -------------------------------------------------------------------------------------------------

def test_create_user_stores_a_user_whose_password_verifies(monkeypatch, users, capsys):
    answer(monkeypatch, ["  alice  "], ["s3cret-pass", "s3cret-pass"])

    cli.create_user()

    stored = users()["alice"]  # surrounding spaces are stripped
    assert stored.enabled and stored.created_at is not None
    assert get_password_hasher().verify(stored.password_hash, "s3cret-pass")
    assert "User 'alice' created successfully" in capsys.readouterr().out


def test_create_user_accepts_a_password_of_exactly_eight_characters(monkeypatch, users):
    answer(monkeypatch, ["bob"], ["12345678", "12345678"])

    cli.create_user()

    assert "bob" in users()


@pytest.mark.parametrize("password, error", [
    ("1234567", "at least 8 characters"),
    ("", "at least 8 characters"),
])
def test_create_user_rejects_a_short_password(monkeypatch, users, capsys, password, error):
    answer(monkeypatch, ["bob"], [password, password])

    run_exiting(cli.create_user, 1)

    assert error in capsys.readouterr().out
    assert users() == {}


def test_create_user_rejects_mismatching_passwords(monkeypatch, users, capsys):
    answer(monkeypatch, ["bob"], ["password-1", "password-2"])

    run_exiting(cli.create_user, 1)

    assert "Passwords do not match" in capsys.readouterr().out
    assert users() == {}


def test_create_user_rejects_an_existing_username(monkeypatch, users, add_user, capsys):
    add_user("alice")
    answer(monkeypatch, ["alice"])  # no password is asked once the name is taken

    run_exiting(cli.create_user, 1)

    assert "already exists" in capsys.readouterr().out
    assert users()["alice"].password_hash == "x"


@pytest.mark.parametrize("name", ["", "   "])
def test_create_user_rejects_an_empty_username(monkeypatch, users, capsys, name):
    answer(monkeypatch, [name])

    run_exiting(cli.create_user, 1)

    assert "Username cannot be empty" in capsys.readouterr().out


@pytest.mark.parametrize("inputs, passwords", [([EOFError()], []), (["bob"], [EOFError()]), (["bob"], ["password-1", EOFError()])])
def test_create_user_needs_an_interactive_terminal(monkeypatch, users, capsys, inputs, passwords):
    answer(monkeypatch, inputs, passwords)

    run_exiting(cli.create_user, 1)

    assert "Interactive terminal required" in capsys.readouterr().out
    assert users() == {}


def test_create_user_needs_basic_auth_enabled(public_mode, monkeypatch, capsys):
    answer(monkeypatch)  # prompting would raise IndexError

    run_exiting(cli.create_user, 1)

    assert "BASIC_AUTH must be enabled" in capsys.readouterr().out


# --- list-users --------------------------------------------------------------------------------------------------

def test_list_users_without_users(database_url, capsys):
    cli.list_users()

    assert "No users found." in capsys.readouterr().out


def test_list_users_shows_state_and_last_use(add_user, capsys):
    used = datetime.datetime(2026, 3, 4, 5, 6, 7, tzinfo=datetime.timezone.utc)
    add_user("alice", enabled=True, last_used_at=used)
    add_user("bob", enabled=False)

    cli.list_users()

    rows = {line.split()[0]: line for line in capsys.readouterr().out.splitlines() if line.startswith(("alice", "bob"))}
    assert "✓" in rows["alice"] and "2026-03-04 05:06:07" in rows["alice"]
    assert "✗" in rows["bob"] and "Never" in rows["bob"]


def test_list_users_needs_basic_auth_enabled(public_mode, capsys):
    run_exiting(cli.list_users, 1)

    assert "BASIC_AUTH must be enabled" in capsys.readouterr().out


# --- delete-user -------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("confirmation", ["yes", "  YES "])
def test_delete_user_removes_the_user_after_confirmation(monkeypatch, users, add_user, capsys, confirmation):
    add_user("alice")
    add_user("bob")
    answer(monkeypatch, ["alice", confirmation])

    cli.delete_user()

    assert set(users()) == {"bob"}
    assert "User 'alice' deleted successfully" in capsys.readouterr().out


@pytest.mark.parametrize("confirmation", ["no", "", "y"])
def test_delete_user_cancelled_keeps_the_user(monkeypatch, users, add_user, capsys, confirmation):
    add_user("alice")
    answer(monkeypatch, ["alice", confirmation])

    run_exiting(cli.delete_user, 0)

    assert "alice" in users()
    assert "Cancelled." in capsys.readouterr().out


def test_delete_user_unknown_name(monkeypatch, users, add_user, capsys):
    add_user("alice")
    answer(monkeypatch, ["nobody"])

    run_exiting(cli.delete_user, 1)

    assert "'nobody' not found" in capsys.readouterr().out
    assert set(users()) == {"alice"}


@pytest.mark.parametrize("name", ["", "  "])
def test_delete_user_rejects_an_empty_username(monkeypatch, users, capsys, name):
    answer(monkeypatch, [name])

    run_exiting(cli.delete_user, 1)

    assert "Username cannot be empty" in capsys.readouterr().out


@pytest.mark.parametrize("inputs", [[EOFError()], ["alice", EOFError()]])
def test_delete_user_needs_an_interactive_terminal(monkeypatch, users, add_user, capsys, inputs):
    add_user("alice")
    answer(monkeypatch, inputs)

    run_exiting(cli.delete_user, 1)

    assert "Interactive terminal required" in capsys.readouterr().out
    assert "alice" in users()


def test_delete_user_needs_basic_auth_enabled(public_mode, capsys):
    run_exiting(cli.delete_user, 1)

    assert "BASIC_AUTH must be enabled" in capsys.readouterr().out


# --- command dispatch --------------------------------------------------------------------------------------------

def test_main_without_a_command_prints_usage(monkeypatch, capsys):
    monkeypatch.setattr("sys.argv", ["cli"])

    run_exiting(cli.main, 1)

    out = capsys.readouterr().out
    assert "Usage:" in out and "create-user" in out and "list-users" in out and "delete-user" in out


def test_main_rejects_an_unknown_command(monkeypatch, capsys):
    monkeypatch.setattr("sys.argv", ["cli", "drop-everything"])

    run_exiting(cli.main, 1)

    assert "Unknown command 'drop-everything'" in capsys.readouterr().out


@pytest.mark.parametrize("command, function", [("create-user", "create_user"), ("list-users", "list_users"),
                                               ("delete-user", "delete_user")])
def test_main_runs_the_named_command_only(monkeypatch, command, function):
    called = []
    for name in ("create_user", "list_users", "delete_user"):
        monkeypatch.setattr(cli, name, lambda name=name: called.append(name))
    monkeypatch.setattr("sys.argv", ["cli", command])

    cli.main()

    assert called == [function]
