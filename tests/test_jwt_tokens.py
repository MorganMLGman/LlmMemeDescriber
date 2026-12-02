"""JWT creation: every token is unique, API tokens keep the jti they ask for."""
from jose import jwt as jose_jwt

from llm_memedescriber.auth import JWTManager

SECRET = "s" * 40


def decode(token):
    return jose_jwt.decode(token, SECRET, algorithms=["HS256"])


def test_two_tokens_for_the_same_user_in_the_same_second_differ():
    manager = JWTManager(SECRET, 30)

    tokens = {manager.create_token("bob") for _ in range(20)}

    assert len(tokens) == 20
    assert len({decode(t)["jti"] for t in tokens}) == 20


def test_an_explicit_jti_is_kept():
    manager = JWTManager(SECRET, 30)

    assert decode(manager.create_token("bob", "my-jti"))["jti"] == "my-jti"


def test_tokens_still_verify_and_carry_the_subject():
    manager = JWTManager(SECRET, 30)

    assert manager.verify_token(manager.create_token("bob"))["sub"] == "bob"
