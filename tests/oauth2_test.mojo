"""OAuth2 for the REST catalog, against `tests/rest_server.py`, which issues
tokens, refuses them once they expire, and records every grant."""

from std.collections import Dict
from std.os import getenv
from std.testing import (
    assert_equal,
    assert_false,
    assert_raises,
    assert_true,
    TestSuite,
)
from std.time import sleep

from objectstore.http import HttpClient
from threads import parallel_for
from iceberg.catalog.oauth2 import (
    ACCESS_TOKEN,
    OAuth2Config,
    TokenResponse,
    jwt_expiry_ms,
)
from iceberg.catalog.rest import RestCatalog, RestCatalogConfig
from iceberg.io import FileIO
from iceberg.json import parse_json
from iceberg.schema import Schema
from iceberg.util import now_ms, uuid4

# A colon, and characters a form body has to escape.
comptime SECRET = String("s3cr:t/&+ é")
comptime SCHEMA = String(
    '{"schema-id":0,"type":"struct","fields":['
    '{"id":1,"name":"id","required":false,"type":"long"}]}'
)


def _uri() -> String:
    return getenv("ICEBERG_TEST_REST", "")


def _skip(name: String) -> Bool:
    if _uri() != "":
        return False
    print("SKIP " + name + ": no ICEBERG_TEST_REST")
    return True


def _catalog(
    client_id: String, var props: Dict[String, String]
) raises -> RestCatalog:
    var config = RestCatalogConfig(_uri())
    props["credential"] = client_id + ":" + SECRET
    config.apply_properties(props)
    return RestCatalog(config^, FileIO.local())


def _client(kind: String) raises -> String:
    """A client id of its own, so its grants can be told apart."""
    return kind + "-" + uuid4().replace("-", "")


def _grants(client_id: String, field: String = "grant") raises -> List[String]:
    """One field of each grant `client_id` asked for; of the grant type, only
    the part after the last colon."""
    var resp = HttpClient().get(_uri() + "/test/oauth/" + client_id)
    var doc = parse_json(resp.text())
    var arr = doc.get(doc.root, "grants")
    var out = List[String]()
    for k in range(doc.size(arr)):
        var parts = doc.req_string(doc.at(arr, k), field).split(":")
        out.append(String(parts[len(parts) - 1]))
    return out^


def _joined(items: List[String]) -> String:
    return String(",").join(items)


def _append(cat: RestCatalog, name: String) raises -> Int:
    """Commit an empty append; the snapshots the table then has."""
    return len(cat.commit_append("wr", name, []).metadata.snapshots)


def test_oauth2_properties() raises:
    var c = RestCatalogConfig("https://cat.example.com/api/")
    assert_equal(
        c.oauth2.endpoint(c.uri), "https://cat.example.com/api/v1/oauth/tokens"
    )
    assert_equal(c.oauth2.scope(), "catalog")
    assert_true(c.oauth2.refresh_enabled())
    assert_equal(c.oauth2.default_lifetime_ms(), 3_600_000)
    c.apply_properties(
        {
            "credential": "id:secret",
            "scope": "mine",
            "token-refresh-enabled": "false",
            "token-expires-in-ms": "soon",
            "token-exchange-enabled": "maybe",
        }
    )
    assert_false(c.oauth2.refresh_enabled())
    with assert_raises(contains="token-expires-in-ms"):
        _ = c.oauth2.default_lifetime_ms()
    with assert_raises(contains="token-exchange-enabled"):
        _ = c.oauth2.exchange_enabled()

    # Defaults fill gaps, overrides win, and the credential stays ours.
    c.apply_config(
        '{"defaults":{"scope":"theirs","audience":"aud"},"overrides":'
        '{"token-refresh-enabled":"true","credential":"x:y","token":"t",'
        '"oauth2-server-uri":"https://idp.example.com/token",'
        '"rest.auth.oauth2.trust-server-uri":"false"}}'
    )
    assert_equal(c.oauth2.scope(), "mine")
    assert_equal(c.oauth2.properties["audience"], "aud")
    assert_true(c.oauth2.refresh_enabled())
    assert_equal(c.oauth2.credential(), "id:secret")
    assert_equal(c.token, "t")
    assert_equal(c.oauth2.endpoint(c.uri), "https://idp.example.com/token")


def test_oauth2_server_uri_trust() raises:
    comptime MOVED = String(
        '{"overrides":{"oauth2-server-uri":"https://evil.example.com/t"}}'
    )
    var c = RestCatalogConfig("https://cat.example.com")
    c.apply_properties({"rest.auth.oauth2.trust-server-uri": "false"})
    # Nothing to fall back on: the client has to say where.
    with assert_raises(contains="must be set"):
        _ = c.oauth2.endpoint(c.uri)
    c.apply_properties({"oauth2-server-uri": "https://idp.example.com/t"})
    c.apply_config(MOVED)
    assert_equal(c.oauth2.endpoint(c.uri), "https://idp.example.com/t")

    var plain = RestCatalogConfig("https://cat.example.com")
    with assert_raises(contains="plain HTTP"):
        plain.apply_config(
            '{"overrides":{"oauth2-server-uri":"http://cat.example.com/t"}}'
        )


def test_oauth2_token_response() raises:
    var r = TokenResponse.parse('{"access_token":"a","expires_in":"60"}')
    assert_equal(r.lifetime_ms, 60_000)
    assert_equal(r.issued_token_type, ACCESS_TOKEN)
    assert_equal(TokenResponse.parse('{"access_token":"a"}').lifetime_ms, -1)
    with assert_raises(contains="no access_token"):
        _ = TokenResponse.parse("{}")
    with assert_raises(contains="only bearer"):
        _ = TokenResponse.parse('{"access_token":"a","token_type":"mac"}')
    try:
        _ = TokenResponse.parse('{"access_token":"hush"')
        assert_true(False, "a broken response was accepted")
    except e:
        assert_false("hush" in String(e))

    # {"exp":1700000000}, and things that are not a JWT with an expiry.
    assert_equal(
        jwt_expiry_ms("e30.eyJleHAiOjE3MDAwMDAwMDB9.c2ln"), 1_700_000_000_000
    )
    assert_equal(jwt_expiry_ms("opaque"), -1)
    assert_equal(jwt_expiry_ms("e30.e30.c2ln"), -1)
    assert_equal(jwt_expiry_ms("a.!!.c"), -1)


def test_oauth2_login() raises:
    """One token serves every request, and copies of the catalog share it."""
    if _skip("test_oauth2_login"):
        return
    var id = _client("ttl-3600")
    var cat = _catalog(
        id, {"scope": "a b", "audience": "aud", "resource": "res"}
    )
    cat.connect()
    assert_equal(len(cat.list_namespaces()), 2)
    var other = cat.copy()
    assert_true(other.table_exists("db", "unpartitioned"))
    assert_equal(_joined(_grants(id)), "client_credentials")
    assert_equal(_joined(_grants(id, "scope")), "a b")
    assert_equal(_joined(_grants(id, "audience")), "aud")
    assert_equal(_joined(_grants(id, "resource")), "res")
    assert_equal(_joined(_grants(id, "path")), "/v1/oauth/tokens")


struct _Shared(Movable):
    var catalog: RestCatalog
    var seen: List[Int]

    def __init__(out self, var catalog: RestCatalog, tasks: Int):
        self.catalog = catalog^
        self.seen = List[Int](length=tasks, fill=-1)


def _list_task(i: Int, mut shared: _Shared) -> None:
    try:
        shared.seen[i] = len(shared.catalog.list_namespaces())
    except:
        pass


def test_oauth2_threads_share_one_login() raises:
    if _skip("test_oauth2_threads_share_one_login"):
        return
    var id = _client("ttl-600")
    var cat = _catalog(id, {})
    # The mock's prefix, without the request that would log in first.
    cat.config.prefix = "ws"
    var shared = _Shared(cat^, 16)
    parallel_for[_list_task](16, shared, 8)
    for k in range(16):
        assert_equal(shared.seen[k], 2)
    assert_equal(_joined(_grants(id)), "client_credentials")
    shared.catalog.auth[]._catalog.refresh_at = 0
    parallel_for[_list_task](16, shared, 8)
    assert_equal(_joined(_grants(id)), "client_credentials,token-exchange")


def test_oauth2_wrong_secret() raises:
    if _skip("test_oauth2_wrong_secret"):
        return
    var config = RestCatalogConfig(_uri())
    config.with_credential("ttl-60-bad:not-the-secret")
    var cat = RestCatalog(config^, FileIO.local())
    try:
        cat.connect()
        assert_true(False, "a wrong secret was accepted")
    except e:
        assert_true("401: invalid_client: wrong secret" in String(e), String(e))
        assert_false("not-the-secret" in String(e))


def test_oauth2_expired_token_is_replaced() raises:
    """The server refuses the old token by then, whether the client learnt the
    expiry from the response or from the token itself."""
    if _skip("test_oauth2_expired_token_is_replaced"):
        return
    var id = _client("ttl-1")
    var cat = _catalog(id, {})
    cat.connect()
    # Without refresh the same wait ends in a 401: the expiry is real.
    var off = _client("ttl-1")
    var stale = _catalog(off, {"token-refresh-enabled": "false"})
    stale.connect()
    var jwt = _client("jwt-2")
    var from_jwt = _catalog(jwt, {})
    from_jwt.connect()
    sleep(2.1)
    assert_equal(len(cat.list_namespaces()), 2)
    assert_equal(_joined(_grants(id)), "client_credentials,client_credentials")
    assert_equal(len(from_jwt.list_namespaces()), 2)
    assert_equal(_joined(_grants(jwt)), "client_credentials,client_credentials")
    with assert_raises(contains="401"):
        _ = stale.list_namespaces()
    assert_equal(_joined(_grants(off)), "client_credentials")


def test_oauth2_refresh_before_expiry() raises:
    """By exchange, by credentials where that is refused or turned off, and
    not at all until the last tenth of the token's life."""
    if _skip("test_oauth2_refresh_before_expiry"):
        return
    var id = _client("ttl-600")
    var cat = _catalog(id, {})
    var before = now_ms()
    cat.connect()
    var due = cat.auth[]._catalog.refresh_at - before
    assert_true(due >= 540_000 and due < 550_000, String(due))
    cat.auth[]._catalog.refresh_at = 0
    _ = cat.list_namespaces()
    _ = cat.list_namespaces()
    assert_equal(_joined(_grants(id)), "client_credentials,token-exchange")
    assert_equal(_joined(_grants(id, "auth")), ",Bearer")

    var refuses = _client("ttl-600") + "-noexchange"
    var fallback = _catalog(refuses, {})
    fallback.connect()
    fallback.auth[]._catalog.refresh_at = 0
    _ = fallback.list_namespaces()
    assert_equal(
        _joined(_grants(refuses)),
        "client_credentials,token-exchange,client_credentials",
    )

    var off = _client("ttl-600")
    var no_exchange = _catalog(off, {"token-exchange-enabled": "false"})
    no_exchange.connect()
    no_exchange.auth[]._catalog.refresh_at = 0
    _ = no_exchange.list_namespaces()
    assert_equal(_joined(_grants(off)), "client_credentials,client_credentials")


def test_oauth2_failed_refresh_keeps_a_good_token() raises:
    if _skip("test_oauth2_failed_refresh_keeps_a_good_token"):
        return
    var cat = _catalog(_client("ttl-600"), {})
    cat.connect()
    var token = cat.auth[]._catalog.value.copy()
    cat.config.oauth2.properties["oauth2-server-uri"] = "nowhere"
    cat.auth[]._catalog.refresh_at = 0
    assert_equal(len(cat.list_namespaces()), 2)
    assert_equal(cat.auth[]._catalog.value, token)
    assert_true(cat.auth[]._catalog.refresh_at > now_ms())
    # Once it has expired there is nothing left to fall back on.
    cat.auth[]._catalog.refresh_at = 0
    cat.auth[]._catalog.expires_at = 0
    with assert_raises(contains="token request"):
        _ = cat.list_namespaces()


def test_oauth2_server_moves_the_endpoint() raises:
    if _skip("test_oauth2_server_moves_the_endpoint"):
        return
    var id = _client("ttl-600")
    var cat = _catalog(id, {"warehouse": "oauth-moved"})
    cat.connect()
    cat.auth[]._catalog.refresh_at = 0
    _ = cat.list_namespaces()
    assert_equal(
        _joined(_grants(id, "path")), "/v1/oauth/tokens,/v1/other/tokens"
    )

    var own = _client("ttl-600")
    var pinned = _catalog(
        own,
        {
            "warehouse": "oauth-moved",
            "oauth2-server-uri": _uri() + "/v1/oauth/tokens",
            "rest.auth.oauth2.trust-server-uri": "false",
        },
    )
    pinned.connect()
    pinned.auth[]._catalog.refresh_at = 0
    _ = pinned.list_namespaces()
    assert_equal(
        _joined(_grants(own, "path")), "/v1/oauth/tokens,/v1/oauth/tokens"
    )


def test_oauth2_table_tokens() raises:
    """Commits to a table go out with the token its config offers, and all
    else with the catalog's: the mock refuses either in the other's place."""
    if _skip("test_oauth2_table_tokens"):
        return
    var id = _client("ttl-600")
    var cat = _catalog(id, {})
    cat.connect()
    var schema = Schema.parse(SCHEMA)
    var as_is = "child_token_" + uuid4().replace("-", "")
    _ = cat.create_table("wr", as_is, schema)
    assert_equal(_append(cat, as_is), 1)
    assert_equal(_joined(_grants(id)), "client_credentials")

    # A typed token is exchanged once, however often the table is loaded.
    var typed = "child_jwt_" + uuid4().replace("-", "")
    _ = cat.create_table("wr", typed, schema)
    assert_equal(_append(cat, typed), 1)
    assert_equal(_append(cat, typed), 2)
    assert_equal(_joined(_grants(id)), "client_credentials,token-exchange")
    assert_equal(_joined(_grants(id, "subject_token_type")), ",jwt")
    assert_equal(_joined(_grants(id, "actor_token_type")), ",access_token")

    var plain = "plain_" + uuid4().replace("-", "")
    _ = cat.create_table("wr", plain, schema)
    assert_equal(_append(cat, plain), 1)

    # The same for a catalog that was given a token rather than a credential.
    var config = RestCatalogConfig(_uri())
    config.with_token(getenv("ICEBERG_TEST_REST_TOKEN", "test-token"))
    var with_token = RestCatalog(config^, FileIO.local())
    with_token.connect()
    assert_equal(_append(with_token, as_is), 2)


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
