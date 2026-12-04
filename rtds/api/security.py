"""Проверка JWT на управляющих эндпоинтах RTDS (issuer — services/auth).

Чистый модуль: без Flask — тестируется изолированно (scripts/smoke.py).
``AUTH_ENABLED`` по умолчанию false → проверка целиком пропускается
(обратная совместимость dev-развёртываний).

Источники ключей (по приоритету):
  1. ``AUTH_PUBLIC_KEY_FILE`` — статический PEM публичного ключа:
     офлайн-режим для edge (сеть до issuer'а не нужна вообще);
  2. JWKS ``GET /.well-known/jwks.json`` с issuer'а — кэш в
     ``jwks_cache.json`` на диске: свежий (< AUTH_JWKS_TTL) используется,
     протух — обновляется, issuer недоступен — работает stale-кэш
     (stale-while-error), т.е. перезапуск RTDS при мёртвом auth
     НЕ блокирует уже выданные токены.

Проверка локальная и stateless: подпись RS256, iss, aud, exp, scope.
"""
import base64
import json
import os
import time
import urllib.request

from jose import jwt, JWTError


def _env_bool(name: str, default: str = 'false') -> bool:
    return os.getenv(name, default).strip().lower() in ('1', 'true', 'on', 'yes')


AUTH_ENABLED = _env_bool('AUTH_ENABLED')
AUTH_ISSUER = os.getenv('AUTH_ISSUER', 'http://localhost:5005')
AUTH_AUDIENCE = os.getenv('AUTH_AUDIENCE', 'rtds')
AUTH_JWKS_URL = os.getenv('AUTH_JWKS_URL',
                          AUTH_ISSUER.rstrip('/') + '/.well-known/jwks.json')
AUTH_PUBLIC_KEY_FILE = os.getenv('AUTH_PUBLIC_KEY_FILE', '')
AUTH_JWKS_TTL = int(os.getenv('AUTH_JWKS_TTL', '300'))
AUTH_NET_TIMEOUT = float(os.getenv('AUTH_NET_TIMEOUT', '3'))
# кэш рядом с модулем (services/dca/rtds/jwks_cache.json)
_CACHE_FILE = os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), 'jwks_cache.json')


class AuthError(Exception):
    """401 — токен не проверен; 403 — проверен, но прав нет."""

    def __init__(self, message: str, status: int = 401):
        super().__init__(message)
        self.status = status


class UnknownKid(AuthError):
    """kid из заголовка не найден в кэше — нужен свежий JWKS."""


# ------------------------------------------------------------- маршруты ----

def required_scope(path: str, method: str) -> str | None:
    """Scope для пути; None — эндпоинт открыт (мониторинг/чтение значений).

    Открыто: /api/state, /api/current, /api/history, GET /api/tags/<name>,
    /spec, /api/docs — probe реестра и мониторинг не требуют токена.
    """
    p = (path or '').rstrip('/') or '/'
    m = (method or 'GET').upper()
    if p == '/api/config':
        return 'config.read' if m == 'GET' else 'config.write'
    if p in ('/api/config/reload', '/api/config/clear'):
        return 'config.write'
    if p.startswith('/api/connectors/') and p.endswith('/restart'):
        return 'connector.restart'
    if p.startswith('/api/tags/') and m == 'POST':
        return 'tag.write'   # пишет DIS (client 'dis'); реестру не нужен
    return None


def bearer_token(authorization_header: str | None) -> str | None:
    if authorization_header and authorization_header.startswith('Bearer '):
        return authorization_header[7:].strip() or None
    return None



# ---------------------------------------------------------------- ключи ----

def _b64url_decode(part: str) -> bytes:
    return base64.urlsafe_b64decode(part + '=' * (-len(part) % 4))


def jwk_to_pem(jwk: dict) -> str:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicNumbers

    n = int.from_bytes(_b64url_decode(jwk['n']), 'big')
    e = int.from_bytes(_b64url_decode(jwk['e']), 'big')
    pub = RSAPublicNumbers(e, n).public_key()
    return pub.public_bytes(
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo).decode()


def _static_keys() -> dict:
    """{kid: pem} из AUTH_PUBLIC_KEY_FILE (офлайн-режим), пусто если нет."""
    if not AUTH_PUBLIC_KEY_FILE or not os.path.exists(AUTH_PUBLIC_KEY_FILE):
        return {}
    pem = open(AUTH_PUBLIC_KEY_FILE, encoding='utf-8').read()
    return {'static': pem}


def _load_cache() -> dict:
    try:
        return json.loads(open(_CACHE_FILE, encoding='utf-8').read())
    except (OSError, ValueError):
        return {}


def _fetch_jwks() -> dict:
    with urllib.request.urlopen(AUTH_JWKS_URL, timeout=AUTH_NET_TIMEOUT) as r:
        return json.loads(r.read().decode())


def get_keys(force: bool = False) -> dict:
    """{kid: pem} — статический ключ важнее JWKS; stale-кэш допустим."""
    static = _static_keys()
    if static:
        return static
    cache = _load_cache()
    fresh = (time.time() - cache.get('cached_at', 0)) < AUTH_JWKS_TTL
    if force or not fresh or not cache.get('keys'):
        try:
            jwks = _fetch_jwks()
            keys = {k['kid']: jwk_to_pem(k) for k in jwks.get('keys', [])}
            if keys:
                cache = {'cached_at': time.time(), 'keys': keys}
                tmp = _CACHE_FILE + '.tmp'
                with open(tmp, 'w', encoding='utf-8') as f:
                    json.dump(cache, f)
                os.replace(tmp, _CACHE_FILE)
        except Exception:
            pass  # issuer недоступен — живём на stale-кэше; без кэша вообще
                  # ниже бросим UnknownKid (fail-closed, осознанно)
    return cache.get('keys', {})


# ------------------------------------------------------------ проверка ----

def verify_token(token: str, keys: dict, issuer: str = None,
                 audience: str = None) -> dict:
    """Чистая проверка: подпись (RS256 по kid), iss, aud, exp. Claims."""
    try:
        header = jwt.get_unverified_header(token)
    except JWTError as exc:
        raise AuthError(f'токен не разобран: {exc}') from exc
    if header.get('alg') != 'RS256':
        raise AuthError(f'алгоритм {header.get("alg")} не принят, нужен RS256')
    kid = header.get('kid')
    if kid in keys:
        candidates = [keys[kid]]
    elif kid is None:
        candidates = list(keys.values())
    else:
        raise UnknownKid(f'неизвестный kid {kid}')
    last = None
    for pem in candidates:
        try:
            return jwt.decode(token, pem, algorithms=['RS256'],
                              issuer=issuer or AUTH_ISSUER,
                              audience=audience or AUTH_AUDIENCE)
        except JWTError as exc:
            last = exc
    raise AuthError(f'проверка не пройдена: {last}')


def check(authorization_header: str | None, path: str,
          method: str) -> dict | None:
    """Точка входа для before_request. None — запрос открыт.
    AuthError.status: 401 нет/плохой токен, 403 нет scope."""
    scope = required_scope(path, method)
    if not AUTH_ENABLED or scope is None:
        return None
    token = bearer_token(authorization_header)
    if not token:
        raise AuthError('требуется Authorization: Bearer <jwt> '
                        '(выдача — services/auth, POST /oauth/token)')
    try:
        claims = verify_token(token, get_keys())
    except UnknownKid:
        # возможная ротация ключа issuer'а — один принудительный refresh
        claims = verify_token(token, get_keys(force=True))
    if scope not in (claims.get('scope') or '').split():
        raise AuthError(f'нужен scope "{scope}", в токене: '
                        f'"{claims.get("scope", "")}"', 403)
    return claims
