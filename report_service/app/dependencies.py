# app/dependencies.py
from fastapi import Depends, HTTPException, Security
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
import jwt
import os
import requests
import logging
import json
from jwt.algorithms import RSAAlgorithm
from functools import lru_cache

logger = logging.getLogger(__name__)

security = HTTPBearer()

KEYCLOAK_URL = os.getenv("KEYCLOAK_URL", "http://keycloak:8080")
KEYCLOAK_REALM = os.getenv("KEYCLOAK_REALM", "reports-realm")


@lru_cache(maxsize=1)
def get_public_key():
    """Получить публичный ключ Keycloak для валидации JWT"""
    try:
        # Получаем JWKS из Keycloak
        jwks_url = f"{KEYCLOAK_URL}/realms/{KEYCLOAK_REALM}/protocol/openid-connect/certs"
        logger.info(f"Fetching JWKS from {jwks_url}")
        response = requests.get(jwks_url)
        response.raise_for_status()
        jwks = response.json()

        # Берем первый ключ
        key = jwks['keys'][0]

        # Конвертируем в PEM
        public_key = RSAAlgorithm.from_jwk(json.dumps(key))
        logger.info("Public key loaded successfully")
        return public_key

    except Exception as e:
        logger.error(f"Error getting public key: {e}")
        raise


async def get_current_user(
        credentials: HTTPAuthorizationCredentials = Security(security)
) -> dict:
    """Проверка JWT токена (локальная валидация)"""
    token = credentials.credentials

    try:
        logger.info("Validating token locally...")

        # Получаем публичный ключ
        public_key = get_public_key()

        # Декодируем и валидируем JWT
        payload = jwt.decode(
            token,
            public_key,
            algorithms=["RS256"],
            options={"verify_signature": True, "verify_exp": True}
        )

        logger.info(f"Token validated for user: {payload.get('preferred_username')}")

        # Возвращаем информацию о пользователе из payload
        return {
            'sub': payload.get('sub'),
            'username': payload.get('preferred_username'),
            'email': payload.get('email'),
            'roles': payload.get('realm_access', {}).get('roles', [])
        }

    except jwt.ExpiredSignatureError:
        logger.error("Token has expired")
        raise HTTPException(status_code=401, detail="Token has expired")
    except jwt.InvalidTokenError as e:
        logger.error(f"Invalid token: {e}")
        raise HTTPException(status_code=401, detail="Invalid authentication credentials")
    except Exception as e:
        logger.error(f"Token validation error: {e}")
        raise HTTPException(status_code=401, detail="Invalid authentication credentials")


async def verify_user_access(
        target_user_id: str,
        current_user: dict = Depends(get_current_user)
) -> bool:
    """Проверка, что пользователь запрашивает только свои данные"""
    current_user_id = current_user.get('sub') or current_user.get('username')

    logger.info(f"Access check: user {current_user_id} trying to access {target_user_id}")

    if current_user_id != target_user_id:
        if 'administrator' not in current_user.get('roles', []):
            raise HTTPException(
                status_code=403,
                detail="Access denied: You can only access your own reports"
            )

    return True