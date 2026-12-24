"""OAuth2 for the REST catalog: getting a token, keeping it fresh, and the
narrower tokens a catalog hands out for single tables.

The properties are Iceberg Java's: `credential` (`client-id:client-secret`, or
only a secret), `scope` (default `catalog`), `oauth2-server-uri` (default
`v1/oauth/tokens` under the catalog), `audience`, `resource`,
`token-refresh-enabled`, `token-exchange-enabled`, `token-expires-in-ms`, and
iceberg-cpp's `rest.auth.oauth2.trust-server-uri`.

There is no background thread. The token is looked at before each request and
replaced once nine tenths of its life, or all but its last five minutes, are
over. A refresh exchanges the current token for a new one (RFC 8693) and falls
back to the client credentials if that is refused, or if the token has already
expired.
"""

from std.collections import Dict
from std.os import abort

from objectstore.http import Header, HttpClient, Response
from threads import Mutex

from ..json import parse_json, substr
from ..util import now_ms
from .rest import url_encode


comptime TOKEN_ENDPOINT = String("v1/oauth/tokens")
comptime TOKEN_EXCHANGE = String(
    "urn:ietf:params:oauth:grant-type:token-exchange"
)
comptime TOKEN_TYPE = String("urn:ietf:params:oauth:token-type:")
comptime ACCESS_TOKEN = TOKEN_TYPE + "access_token"

comptime TRUST_SERVER_URI = String("rest.auth.oauth2.trust-server-uri")
comptime SERVER_URI = String("oauth2-server-uri")

comptime MAX_REFRESH_WINDOW_MS = Int64(300_000)
comptime REFRESH_RETRY_MS = Int64(30_000)
comptime NEVER = Int64.max


def _is_absolute(uri: String) -> Bool:
    return uri.startswith("http://") or uri.startswith("https://")


struct OAuth2Config(Copyable, Movable):
    """The OAuth2 properties of a REST catalog."""

    var properties: Dict[String, String]
    """Only the OAuth2 ones, and only those somebody set."""

    def __init__(out self):
        self.properties = Dict[String, String]()

    @staticmethod
    def _keys() -> List[String]:
        """What both the client and the server's config may set. A credential
        is only ever the client's own."""
        return [
            "scope",
            SERVER_URI,
            "audience",
            "resource",
            "token-refresh-enabled",
            "token-exchange-enabled",
            "token-expires-in-ms",
        ]

    def apply_properties(mut self, props: Dict[String, String]):
        """Take the client's own OAuth2 properties."""
        var keys = Self._keys()
        keys.append("credential")
        keys.append(TRUST_SERVER_URI)
        for k in range(len(keys)):
            if keys[k] in props:
                self.properties[keys[k]] = props.get(keys[k], "")

    def apply_server(
        mut self,
        defaults: Dict[String, String],
        overrides: Dict[String, String],
        catalog_uri: String,
    ) raises:
        """Merge a `GET /v1/config` response: `defaults` fill gaps, and
        `overrides` win.

        With `rest.auth.oauth2.trust-server-uri` false the token endpoint
        stays the client's. The client secret goes to that endpoint, so an
        HTTPS catalog may not move it to plain HTTP either.
        """
        var trusted = self._bool(TRUST_SERVER_URI, True)
        var keys = Self._keys()
        for k in range(len(keys)):
            if keys[k] == SERVER_URI and not trusted:
                continue
            var value: String
            if keys[k] in overrides:
                value = overrides.get(keys[k], "")
            elif keys[k] in defaults and keys[k] not in self.properties:
                value = defaults.get(keys[k], "")
            else:
                continue
            if (
                keys[k] == SERVER_URI
                and catalog_uri.startswith("https://")
                and value.startswith("http://")
            ):
                raise Error(
                    "iceberg: the catalog's config moves the OAuth2 token"
                    " endpoint from HTTPS to plain HTTP: "
                    + value
                )
            self.properties[keys[k]] = value^

    def _bool(self, key: String, default: Bool) raises -> Bool:
        if key not in self.properties:
            return default
        var v = self.properties[key].lower()
        if v == "true":
            return True
        if v == "false":
            return False
        raise Error("iceberg: " + key + " must be true or false, not " + v)

    def credential(self) -> String:
        return self.properties.get("credential", "")

    def scope(self) -> String:
        return self.properties.get("scope", "catalog")

    def refresh_enabled(self) raises -> Bool:
        return self._bool("token-refresh-enabled", True)

    def exchange_enabled(self) raises -> Bool:
        return self._bool("token-exchange-enabled", True)

    def default_lifetime_ms(self) raises -> Int64:
        """How long a token lasts when its response does not say."""
        var v = self.properties.get("token-expires-in-ms", "3600000")
        try:
            return Int64(atol(v))
        except:
            raise Error(
                "iceberg: token-expires-in-ms must be a whole number, not " + v
            )

    def endpoint(self, catalog_uri: String) raises -> String:
        """The token endpoint; a relative one is under the catalog's URI."""
        var uri = self.properties.get(SERVER_URI, TOKEN_ENDPOINT)
        if _is_absolute(uri):
            return uri^
        if not self._bool(TRUST_SERVER_URI, True):
            raise Error(
                "iceberg: "
                + TRUST_SERVER_URI
                + " is false, so "
                + SERVER_URI
                + " must be set to an http:// or https:// URL"
            )
        while uri.startswith("/"):
            uri = substr(uri, 1, uri.byte_length())
        return catalog_uri + "/" + uri


# ── requests ────────────────────────────────────────────────────────────────


@fieldwise_init
struct TokenResponse(Copyable, Movable):
    """A successful answer from a token endpoint."""

    var access_token: String
    var issued_token_type: String
    var lifetime_ms: Int64
    """From `expires_in`, or a JWT's own `exp`; -1 when neither is there."""

    @staticmethod
    def parse(body: String) raises -> Self:
        """The body is never quoted in an error: it holds a token."""
        var token: String
        var kind: String
        var issued: String
        var lifetime = Int64(-1)
        try:
            var doc = parse_json(body)
            token = doc.opt_string(doc.root, "access_token", "")
            kind = doc.opt_string(doc.root, "token_type", "bearer")
            issued = doc.opt_string(doc.root, "issued_token_type", ACCESS_TOKEN)
            var e = doc.get(doc.root, "expires_in")
            if e >= 0 and not doc.is_null(e):
                try:
                    lifetime = doc.as_int(e) * 1000
                except:
                    # Some identity providers send it as a string.
                    lifetime = Int64(atol(doc.as_string(e))) * 1000
        except:
            raise Error("iceberg: the OAuth2 token response cannot be read")
        if token == "":
            raise Error(
                "iceberg: the OAuth2 token response has no access_token"
            )
        if kind.lower() != "bearer":
            raise Error(
                "iceberg: the OAuth2 token is of type "
                + kind
                + ", and only bearer tokens can be used"
            )
        if lifetime < 0:
            var expires = jwt_expiry_ms(token)
            if expires >= 0:
                lifetime = max(expires - now_ms(), 0)
        return Self(token^, issued^, lifetime)


def jwt_expiry_ms(token: String) -> Int64:
    """The `exp` of a JWT, in milliseconds since the epoch, or -1. The
    signature is the server's to check, not a client's."""
    var parts = token.split(".")
    if len(parts) != 3:
        return -1
    var payload = List[UInt8]()
    var acc = 0
    var bits = 0
    for c in parts[1].as_bytes():
        var v: Int
        if c >= 65 and c <= 90:
            v = Int(c) - 65
        elif c >= 97 and c <= 122:
            v = Int(c) - 71
        elif c >= 48 and c <= 57:
            v = Int(c) + 4
        elif c == 45 or c == 43:  # '-', or '+' outside base64url
            v = 62
        elif c == 95 or c == 47:  # '_' or '/'
            v = 63
        elif c == 61:  # padding
            break
        else:
            return -1
        acc = ((acc << 6) | v) & 0xFFFFFF
        bits += 6
        if bits >= 8:
            bits -= 8
            payload.append(UInt8((acc >> bits) & 0xFF))
    try:
        var doc = parse_json(String(from_utf8=Span(payload)))
        var e = doc.get(doc.root, "exp")
        if e < 0:
            return -1
        var seconds = doc.as_float(e)
        if seconds < 0 or seconds > 1e12:
            return -1
        return Int64(seconds) * 1000
    except:
        return -1


def _form_field(mut body: String, name: String, value: String):
    if value == "":
        return
    if body != "":
        body += "&"
    body += name + "=" + url_encode(value)


def _token_error(url: String, resp: Response) -> Error:
    """RFC 6749's `{"error", "error_description"}`, or Iceberg's own
    `ErrorModel`."""
    var detail = String()
    try:
        var doc = parse_json(resp.text())
        var e = doc.get(doc.root, "error")
        try:
            detail = doc.as_string(e)
            var more = doc.opt_string(doc.root, "error_description", "")
            if more != "":
                detail += ": " + more
        except:
            detail = doc.opt_string(e, "message", "")
    except:
        pass
    return Error(
        "iceberg: the OAuth2 token request to "
        + url
        + " failed with "
        + String(resp.status)
        + (": " + detail if detail != "" else "")
    )


def _request_token(
    client: HttpClient, url: String, form: String, bearer: String
) raises -> TokenResponse:
    var headers = List[Header]()
    headers.append(Header("Accept", "application/json"))
    headers.append(Header("Content-Type", "application/x-www-form-urlencoded"))
    if bearer != "":
        headers.append(Header("Authorization", "Bearer " + bearer))
    # Asking twice for a token does no harm, so a POST may be repeated here.
    var http = client.copy()
    http.retry.retry_non_idempotent = True
    var resp = http.post(url, form.as_bytes(), headers)
    if not resp.ok():
        var err = _token_error(url, resp)
        raise err^
    return TokenResponse.parse(resp.text())


def fetch_token(
    client: HttpClient, url: String, config: OAuth2Config
) raises -> TokenResponse:
    """The `client_credentials` grant."""
    var credential = config.credential()
    var form = String()
    _form_field(form, "grant_type", "client_credentials")
    var colon = credential.find(":").or_else(-1)
    if colon >= 0:
        _form_field(form, "client_id", substr(credential, 0, colon))
    _form_field(
        form,
        "client_secret",
        substr(credential, colon + 1, credential.byte_length()),
    )
    _form_field(form, "scope", config.scope())
    _form_field(form, "audience", config.properties.get("audience", ""))
    _form_field(form, "resource", config.properties.get("resource", ""))
    return _request_token(client, url, form, "")


def exchange_token(
    client: HttpClient,
    url: String,
    config: OAuth2Config,
    bearer: String,
    subject: String,
    subject_type: String,
    actor: String = "",
    actor_type: String = "",
) raises -> TokenResponse:
    """The token exchange grant: `subject` for a new token, on behalf of
    `actor` when there is one."""
    var form = String()
    _form_field(form, "grant_type", TOKEN_EXCHANGE)
    _form_field(form, "scope", config.scope())
    _form_field(form, "subject_token", subject)
    _form_field(form, "subject_token_type", subject_type)
    if actor != "":
        _form_field(form, "actor_token", actor)
        _form_field(form, "actor_token_type", actor_type)
    _form_field(form, "audience", config.properties.get("audience", ""))
    _form_field(form, "resource", config.properties.get("resource", ""))
    return _request_token(client, url, form, bearer)


# ── the session ─────────────────────────────────────────────────────────────


struct _Token(Copyable, Movable):
    """A token in use, and when to replace it."""

    var value: String
    var type: String
    var refresh_at: Int64
    var expires_at: Int64
    """`NEVER` when nobody said: `refresh_at` is then a guess."""

    def __init__(out self):
        self.value = ""
        self.type = ACCESS_TOKEN
        self.refresh_at = NEVER
        self.expires_at = NEVER

    def __init__(
        out self, var r: TokenResponse, asked_at: Int64, default_ms: Int64
    ):
        self.value = r.access_token.copy()
        self.type = r.issued_token_type.copy()
        var lifetime = r.lifetime_ms if r.lifetime_ms >= 0 else default_ms
        self.refresh_at = (
            asked_at + lifetime - min(lifetime // 10, MAX_REFRESH_WINDOW_MS)
        )
        self.expires_at = asked_at + lifetime if r.lifetime_ms >= 0 else NEVER


@fieldwise_init
struct _TableToken(Copyable, Movable):
    """What a `loadTable` response's `config` offered for one table."""

    var type: String
    """Empty for a `token`, which is used as it is; else the token type of a
    subject to exchange."""
    var subject: String
    var exchanged: _Token


def _new_mutex() -> Mutex:
    try:
        return Mutex()
    except e:
        abort(String(e))


struct OAuth2Session(Movable):
    """The tokens one catalog holds. Copies of a `RestCatalog` share it, and a
    lock makes it safe to use from several threads: they wait for one refresh
    rather than each doing their own."""

    var _mutex: Mutex
    var _identity: String
    """The credential the catalog token was obtained with."""
    var _catalog: _Token
    var _tables: Dict[String, _TableToken]

    def __init__(out self):
        self._mutex = _new_mutex()
        self._identity = ""
        self._catalog = _Token()
        self._tables = Dict[String, _TableToken]()

    def bearer(
        mut self,
        config: OAuth2Config,
        catalog_uri: String,
        static_token: String,
        client: HttpClient,
        table_url: String = "",
    ) raises -> String:
        """The bearer token for the next request, or "" for none: the table's
        own when `table_url` names one that has it, else the catalog's."""
        self._mutex.lock()
        try:
            var token = self._bearer(
                config, catalog_uri, static_token, client, table_url
            )
            self._mutex.unlock()
            return token^
        except e:
            self._mutex.unlock()
            raise e^

    def _bearer(
        mut self,
        config: OAuth2Config,
        catalog_uri: String,
        static_token: String,
        client: HttpClient,
        table_url: String,
    ) raises -> String:
        var token = static_token.copy()
        var type = ACCESS_TOKEN
        if config.credential() != "":
            self._refresh(config, config.endpoint(catalog_uri), client)
            token = self._catalog.value.copy()
            type = self._catalog.type.copy()
        if token == "" or table_url == "":
            return token^
        var key = _table_key(config, static_token, table_url)
        if key not in self._tables:
            return token^
        ref table = self._tables[key]
        if table.type == "":
            return table.subject.copy()
        var now = now_ms()
        if table.exchanged.value == "" or now >= table.exchanged.refresh_at:
            table.exchanged = _Token(
                exchange_token(
                    client,
                    config.endpoint(catalog_uri),
                    config,
                    token,
                    table.subject,
                    table.type,
                    token,
                    type,
                ),
                now,
                config.default_lifetime_ms(),
            )
        return table.exchanged.value.copy()

    def _refresh(
        mut self, config: OAuth2Config, url: String, client: HttpClient
    ) raises:
        """Leave a usable catalog token in place, or raise."""
        var now = now_ms()
        var identity = config.credential() + "\n" + config.scope()
        if identity != self._identity:
            self._catalog = _Token()
            self._identity = identity^
        var fresh = self._catalog.value == ""
        var expired = now >= self._catalog.expires_at
        if not fresh:
            if now < self._catalog.refresh_at or not config.refresh_enabled():
                return
            if config.exchange_enabled() and not expired:
                try:
                    self._catalog = _Token(
                        exchange_token(
                            client,
                            url,
                            config,
                            self._catalog.value,
                            self._catalog.value,
                            self._catalog.type,
                        ),
                        now,
                        config.default_lifetime_ms(),
                    )
                    return
                except:
                    # Not every server offers the exchange; the credentials
                    # always work.
                    pass
        try:
            self._catalog = _Token(
                fetch_token(client, url, config),
                now,
                config.default_lifetime_ms(),
            )
        except e:
            if fresh or expired:
                raise e^
            # The old token is still good. Ask again a little later, and at
            # the latest when it expires.
            self._catalog.refresh_at = min(
                now + REFRESH_RETRY_MS, self._catalog.expires_at
            )

    def note_table(
        mut self,
        config: OAuth2Config,
        static_token: String,
        table_url: String,
        table_config: Dict[String, String],
    ):
        """Remember the token a table's `config` carries, or that it has none.

        `token` comes first, then the typed tokens in Java's order of
        preference; those are exchanged when a commit first needs one.
        """
        var type = String()
        var subject = table_config.get("token", "")
        if subject == "":
            for name in ["id_token", "access_token", "jwt", "saml2", "saml1"]:
                type = TOKEN_TYPE + name
                subject = table_config.get(type, "")
                if subject != "":
                    break
        var key = _table_key(config, static_token, table_url)
        self._mutex.lock()
        if subject == "":
            _ = self._tables.pop(key, _TableToken("", "", _Token()))
        else:
            var known = self._tables.get(key)
            if (
                not known
                or known.value().type != type
                or known.value().subject != subject
            ):
                self._tables[key] = _TableToken(type^, subject^, _Token())
        self._mutex.unlock()


def _table_key(
    config: OAuth2Config, static_token: String, table_url: String
) -> String:
    """A table's token belongs to whoever loaded the table."""
    return config.credential() + "\n" + static_token + "\n" + table_url
