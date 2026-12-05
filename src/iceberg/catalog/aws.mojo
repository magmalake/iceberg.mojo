"""AWS request signing for the catalogs: SigV4 over objectstore's `sigv4`.

Two callers: `RestCatalog`, when `rest.sigv4-enabled` asks it to sign its
requests the way PyIceberg's `SigV4Adapter` does (Glue's Iceberg REST endpoint,
S3 Tables, API Gateway in front of a catalog), and `GlueCatalog`, whose every
request is a signed JSON `POST`.

The signature is the generic, non-S3 flavour: the path is normalized and each
segment percent-encoded once more on top of the encoding it already has in the
URL (botocore's `SigV4Auth` does exactly this, and AWS verifies against it),
query parameters are decoded and re-encoded, and the payload hash is the
SHA-256 of the body. `x-amz-content-sha256` is sent and signed too, as
PyIceberg's adapter does; every AWS service accepts it.

Credentials are resolved the way PyIceberg resolves them for a catalog: the
catalog's own prefix first (`glue.access-key-id`, …), then `client.*`, then
`s3.*` — the names the S3 `FileIO` reads — then the `AWS_*` environment, and
last the EC2 instance role, which is only asked when no endpoint override
points somewhere else.
"""

from std.collections import Dict
from std.os import getenv

from objectstore.crypto import sha256_hex
from objectstore.http import Header
from objectstore.s3 import instance_credentials
from objectstore.sigv4 import AmzTime, QueryParam, sign_request

from ..json import substr


comptime DEFAULT_SIGNING_REGION = String("us-east-1")


@fieldwise_init
struct UrlParts(Copyable, Movable):
    """A URL taken apart the way the signer needs it."""

    var scheme: String
    var host: String
    """`host[:port]`, default ports dropped — what curl sends as `Host`."""
    var path: String
    """The path exactly as it travels, percent-encoding included."""
    var query: String
    """The raw query string, without the `?`."""


def split_url(url: String) raises -> UrlParts:
    """`scheme://host[:port]/path?query` into its parts."""
    var sep = url.find("://").or_else(-1)
    if sep < 0:
        raise Error("iceberg: not an absolute URL: " + url)
    var scheme = substr(url, 0, sep)
    var rest = substr(url, sep + 3, url.byte_length())
    var host = rest
    var path = String("/")
    var query = String("")
    var slash = rest.find("/").or_else(-1)
    var qmark = rest.find("?").or_else(-1)
    if slash >= 0 and (qmark < 0 or slash < qmark):
        host = substr(rest, 0, slash)
        path = substr(rest, slash, rest.byte_length())
    elif qmark >= 0:
        host = substr(rest, 0, qmark)
        path = String("/") + substr(rest, qmark, rest.byte_length())
    var q = path.find("?").or_else(-1)
    if q >= 0:
        query = substr(path, q + 1, path.byte_length())
        path = substr(path, 0, q)
    if scheme == "https" and host.endswith(":443"):
        host = substr(host, 0, host.byte_length() - 4)
    elif scheme == "http" and host.endswith(":80"):
        host = substr(host, 0, host.byte_length() - 3)
    return UrlParts(scheme^, host^, path^, query^)


def _hex_value(c: UInt8) -> Int:
    if c >= 48 and c <= 57:
        return Int(c) - 48
    if c >= 65 and c <= 70:
        return Int(c) - 55
    if c >= 97 and c <= 102:
        return Int(c) - 87
    return -1


def percent_decode(s: String) -> String:
    """`%XX` escapes back to bytes; anything malformed is left as it is."""
    var b = s.as_bytes()
    var out = List[UInt8]()
    var k = 0
    while k < len(b):
        if b[k] == 37 and k + 2 < len(b):
            var hi = _hex_value(b[k + 1])
            var lo = _hex_value(b[k + 2])
            if hi >= 0 and lo >= 0:
                out.append(UInt8(hi * 16 + lo))
                k += 3
                continue
        out.append(b[k])
        k += 1
    return String(StringSpan(unsafe_from_utf8=Span(out)))


def query_params(query: String) -> List[QueryParam]:
    """A raw query string as decoded `QueryParam`s, which the signer encodes."""
    var out = List[QueryParam]()
    if query == "":
        return out^
    var pairs = query.split("&")
    for k in range(len(pairs)):
        var pair = String(pairs[k])
        if pair == "":
            continue
        var eq = pair.find("=").or_else(-1)
        if eq < 0:
            out.append(QueryParam(percent_decode(pair), String("")))
        else:
            out.append(
                QueryParam(
                    percent_decode(substr(pair, 0, eq)),
                    percent_decode(substr(pair, eq + 1, pair.byte_length())),
                )
            )
    return out^


def _first(
    props: Dict[String, String], keys: List[String], env: List[String]
) raises -> String:
    for k in range(len(keys)):
        if keys[k] in props and props[keys[k]] != "":
            return props[keys[k]]
    for k in range(len(env)):
        var v = getenv(env[k], "")
        if v != "":
            return v^
    return String("")


struct AwsSigner(Copyable, Movable):
    """Credentials, region and service name: everything SigV4 needs."""

    var access_key_id: String
    var secret_access_key: String
    var session_token: String
    var region: String
    var service: String

    def __init__(
        out self,
        var access_key_id: String,
        var secret_access_key: String,
        var session_token: String,
        var region: String,
        var service: String,
    ):
        self.access_key_id = access_key_id^
        self.secret_access_key = secret_access_key^
        self.session_token = session_token^
        self.region = region^
        self.service = service^

    def __init__(out self):
        self.access_key_id = ""
        self.secret_access_key = ""
        self.session_token = ""
        self.region = DEFAULT_SIGNING_REGION
        self.service = ""

    @staticmethod
    def from_properties(
        props: Dict[String, String],
        prefix: String,
        var service: String,
        region_key: String,
        allow_instance_role: Bool = True,
    ) raises -> Self:
        """Resolve credentials and region from catalog properties.

        `prefix` is the catalog's own property prefix (`glue`, or `rest` for
        the REST catalog, which has no credential properties of its own and
        so starts at `client.*`). `region_key` is the property that names the
        signing region first (`glue.region`, `rest.signing-region`).
        """
        var key_names: List[String] = [
            prefix + ".access-key-id",
            "client.access-key-id",
            "s3.access-key-id",
        ]
        var secret_names: List[String] = [
            prefix + ".secret-access-key",
            "client.secret-access-key",
            "s3.secret-access-key",
        ]
        var token_names: List[String] = [
            prefix + ".session-token",
            "client.session-token",
            "s3.session-token",
        ]
        var region_names: List[String] = [
            region_key,
            prefix + ".region",
            "client.region",
            "s3.region",
        ]
        var no_env = List[String]()
        var key = _first(props, key_names, no_env)
        var secret = _first(props, secret_names, no_env)
        var token = _first(props, token_names, no_env)
        if key == "" or secret == "":
            # Properties name a credential as a whole or not at all: a key
            # from one place and a secret from another would only ever fail.
            var env_key: List[String] = ["AWS_ACCESS_KEY_ID"]
            var env_secret: List[String] = ["AWS_SECRET_ACCESS_KEY"]
            var env_token: List[String] = ["AWS_SESSION_TOKEN"]
            key = _first(props, List[String](), env_key)
            secret = _first(props, List[String](), env_secret)
            token = _first(props, List[String](), env_token)
        if (key == "" or secret == "") and allow_instance_role:
            var role = instance_credentials()
            if role:
                var c = role.take()
                key = c.access_key_id
                secret = c.secret_access_key
                token = c.session_token
        var env_region: List[String] = ["AWS_REGION", "AWS_DEFAULT_REGION"]
        var region = _first(props, region_names, env_region)
        if region == "":
            region = DEFAULT_SIGNING_REGION
        return Self(key^, secret^, token^, region^, service^)

    def has_credentials(self) -> Bool:
        return self.access_key_id != "" and self.secret_access_key != ""

    def sign(
        self,
        method: String,
        url: String,
        headers: List[Header],
        body: Span[UInt8, _],
    ) raises -> List[Header]:
        """`headers` plus `Host`, `x-amz-date`, `x-amz-content-sha256`, the
        session token when there is one, and `Authorization`.

        Every header passed in is signed. A caller's own `Authorization`
        (a bearer token) cannot travel next to the SigV4 one, so it is moved
        to `Original-Authorization`, as PyIceberg's adapter moves it.
        """
        if not self.has_credentials():
            raise Error(
                "iceberg: SigV4 signing needs credentials: set"
                " client.access-key-id and client.secret-access-key (or the"
                " catalog's own, or AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY)"
            )
        var parts = split_url(url)
        var payload_hash = sha256_hex(body)
        var when = AmzTime.now()
        var out = List[Header]()
        out.append(Header("Host", parts.host))
        for k in range(len(headers)):
            if headers[k].name.lower() == "authorization":
                out.append(Header("Original-Authorization", headers[k].value))
            elif headers[k].name.lower() != "host":
                out.append(headers[k].copy())
        out.append(Header("x-amz-date", when.amz_date))
        out.append(Header("x-amz-content-sha256", payload_hash))
        if self.session_token != "":
            out.append(Header("x-amz-security-token", self.session_token))
        var signed = sign_request(
            method,
            parts.path,
            query_params(parts.query),
            out,
            payload_hash,
            self.access_key_id,
            self.secret_access_key,
            self.region,
            self.service,
            when,
            # Every service but S3 signs the normalized, re-encoded path.
            normalize=True,
        )
        out.append(Header("Authorization", signed.authorization))
        return out^
