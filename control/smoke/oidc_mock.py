"""A tiny OpenID Connect provider for the control plane's SSO checks. Test use only: it signs in whoever
the test says, with no password.

    python oidc_mock.py   # serves OIDC_MOCK_ISSUER (default http://oidc-mock:9999) on port 9999

POST /next with JSON claims ({"sub", "preferred_username", "groups"}) sets who the next authorization signs
in; with "userinfo", the userinfo endpoint answers those claims instead of the ID token's. Then the usual
authorization code flow: discovery, /authorize (redirects straight back with a code), /token (the client's
secret required, each code works once), /jwks and /userinfo. ID tokens are RS256-signed.
"""
import base64
import json
import os
import secrets
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlencode, urlsplit

from authlib.jose import JsonWebKey, jwt

ISSUER = os.environ.get("OIDC_MOCK_ISSUER", "http://oidc-mock:9999")
CLIENT_ID = os.environ.get("OIDC_MOCK_CLIENT_ID", "limnos")
CLIENT_SECRET = os.environ.get("OIDC_MOCK_CLIENT_SECRET", "mock-secret")
KEY = JsonWebKey.generate_key("RSA", 2048, is_private=True, options={"kid": "mock"})
nxt = {"sub": "nobody"}  # who the next authorization signs in
codes = {}  # code -> (claims, nonce, redirect_uri)
access = {}  # access token -> userinfo claims


class Handler(BaseHTTPRequestHandler):
    def send(self, status, body=None, headers=()):
        data = json.dumps(body).encode() if body is not None else b""
        self.send_response(status)
        for k, v in headers:
            self.send_header(k, v)
        if body is not None:
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode()

    def do_GET(self):
        url = urlsplit(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        if url.path == "/.well-known/openid-configuration":
            return self.send(200, {
                "issuer": ISSUER, "authorization_endpoint": f"{ISSUER}/authorize", "token_endpoint": f"{ISSUER}/token",
                "jwks_uri": f"{ISSUER}/jwks", "userinfo_endpoint": f"{ISSUER}/userinfo", "response_types_supported": ["code"], "subject_types_supported": ["public"],
                "id_token_signing_alg_values_supported": ["RS256"], "scopes_supported": ["openid", "profile", "email"],
                "token_endpoint_auth_methods_supported": ["client_secret_basic", "client_secret_post"]})
        if url.path == "/jwks":
            return self.send(200, {"keys": [KEY.as_dict(is_private=False)]})
        if url.path == "/userinfo":
            claims = access.get(self.headers.get("Authorization", "").removeprefix("Bearer "))
            return self.send(200, claims) if claims else self.send(401, {"error": "invalid_token"})
        if url.path == "/authorize":
            if q.get("client_id") != CLIENT_ID or q.get("response_type") != "code" or not q.get("redirect_uri"):
                return self.send(400, {"error": "invalid_request"})
            code = secrets.token_urlsafe(16)
            codes[code] = (dict(nxt), q.get("nonce"), q["redirect_uri"])
            back = q["redirect_uri"] + "?" + urlencode({"code": code, "state": q.get("state", "")})
            return self.send(302, headers=[("Location", back)])
        self.send(404, {"error": "not_found"})

    def do_POST(self):
        url, raw = urlsplit(self.path), self.body()
        if url.path == "/next":
            nxt.clear()
            nxt.update(json.loads(raw))
            return self.send(200, {"ok": True})
        if url.path == "/token":
            form = {k: v[0] for k, v in parse_qs(raw).items()}
            client = (form.get("client_id"), form.get("client_secret"))
            auth = self.headers.get("Authorization", "")
            if auth.startswith("Basic "):
                client = tuple(base64.b64decode(auth[6:]).decode().split(":", 1))
            if client != (CLIENT_ID, CLIENT_SECRET):
                return self.send(401, {"error": "invalid_client"})
            claims, nonce, redirect_uri = codes.pop(form.get("code"), (None, None, None))
            if claims is None or form.get("redirect_uri") != redirect_uri:
                return self.send(400, {"error": "invalid_grant"})
            info = claims.pop("userinfo", None) or dict(claims)
            now = int(time.time())
            id_token = jwt.encode({"alg": "RS256", "kid": "mock"}, {
                **claims, "iss": ISSUER, "aud": CLIENT_ID, "iat": now, "exp": now + 300,
                **({"nonce": nonce} if nonce else {})}, KEY).decode()
            token = secrets.token_urlsafe(16)
            access[token] = info
            return self.send(200, {"access_token": token, "token_type": "Bearer",
                                   "expires_in": 300, "id_token": id_token})
        self.send(404, {"error": "not_found"})

    def log_message(self, fmt, *args):
        pass


if __name__ == "__main__":
    print(f"mock OIDC provider at {ISSUER}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 9999), Handler).serve_forever()
