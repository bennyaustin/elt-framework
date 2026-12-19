import asyncio
from datetime import datetime, timedelta, timezone

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import HTTPException
from fastapi.security import HTTPAuthorizationCredentials
from jose import jwk, jwt

from app.auth.aad import verify_token
from app.config import Settings


@pytest.fixture(scope="module")
def signing_key():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private_key = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    public_key = key.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    return private_key, {
        **jwk.construct(public_key, algorithm="RS256").to_dict(),
        "kid": "test-key",
    }


@pytest.fixture
def settings():
    return Settings(
        _env_file=None,
        sql_server="localhost",
        api_aad_tenant_id="00000000-0000-0000-0000-000000000000",
        api_aad_audience="api://test",
        api_aad_v2_audience="11111111-1111-1111-1111-111111111111",
        api_aad_allowed_app_ids="allowed-client",
        auth_disabled=False,
    )


@pytest.fixture(params=["1.0", "2.0"])
def claims(request, settings):
    is_v1 = request.param == "1.0"
    return {
        "ver": request.param,
        "iss": (
            f"https://sts.windows.net/{settings.api_aad_tenant_id}/"
            if is_v1
            else f"https://login.microsoftonline.com/{settings.api_aad_tenant_id}/v2.0"
        ),
        "aud": settings.api_aad_audience if is_v1 else settings.api_aad_v2_audience,
        "exp": int((datetime.now(timezone.utc) + timedelta(minutes=5)).timestamp()),
        "appid" if is_v1 else "azp": "allowed-client",
    }


@pytest.fixture
def validate(signing_key, settings, mocker):
    private_key, public_key = signing_key
    get_jwks = mocker.patch(
        "app.auth.aad._get_jwks", return_value={"keys": [public_key]}
    )

    def run(claims, key=private_key):
        token = jwt.encode(
            claims, key, algorithm="RS256", headers={"kid": "test-key"}
        )
        credentials = HTTPAuthorizationCredentials(scheme="Bearer", credentials=token)
        return asyncio.run(verify_token(credentials=credentials, settings=settings))

    return run, get_jwks


def test_accepts_both_versions(claims, settings, validate):
    run, get_jwks = validate

    assert run(claims) == claims
    discovery_path = "discovery/keys" if claims["ver"] == "1.0" else "discovery/v2.0/keys"
    get_jwks.assert_called_once_with(
        f"https://login.microsoftonline.com/{settings.api_aad_tenant_id}/{discovery_path}"
    )


@pytest.mark.parametrize(
    ("claim", "value", "detail"),
    [
        ("iss", "https://sts.windows.net/another-tenant/", "Invalid issuer"),
        ("aud", "another-api", "Invalid audience"),
        ("exp", 1, "Signature has expired"),
        ("ver", "3.0", "Unsupported access token version"),
        ("ver", None, "Unsupported access token version"),
    ],
)
def test_rejects_invalid_claims(claims, validate, claim, value, detail):
    run, _ = validate
    claims[claim] = value

    with pytest.raises(HTTPException) as exc:
        run(claims)

    assert exc.value.status_code == 401
    assert detail in exc.value.detail


def test_rejects_issuer_from_other_version(claims, settings, validate):
    run, _ = validate
    claims["iss"] = (
        settings.aad_authority
        if claims["ver"] == "1.0"
        else f"https://sts.windows.net/{settings.api_aad_tenant_id}/"
    )

    with pytest.raises(HTTPException) as exc:
        run(claims)

    assert exc.value.status_code == 401
    assert "Invalid issuer" in exc.value.detail


def test_rejects_invalid_signature(claims, validate):
    run, _ = validate
    other_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    other_private_key = other_key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )

    with pytest.raises(HTTPException) as exc:
        run(claims, key=other_private_key)

    assert exc.value.status_code == 401
    assert "Signature verification failed" in exc.value.detail


def test_rejects_disallowed_caller(claims, validate):
    run, _ = validate
    claims["appid" if claims["ver"] == "1.0" else "azp"] = "another-client"

    with pytest.raises(HTTPException) as exc:
        run(claims)

    assert exc.value.status_code == 403


def test_v2_audience_defaults_to_existing_setting(settings, validate):
    run, _ = validate
    settings.api_aad_v2_audience = None
    claims = {
        "ver": "2.0",
        "iss": settings.aad_authority,
        "aud": settings.api_aad_audience,
        "azp": "allowed-client",
        "exp": int((datetime.now(timezone.utc) + timedelta(minutes=5)).timestamp()),
    }

    assert run(claims) == claims
