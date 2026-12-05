"""Server-side SigV4 verification for the test mocks, the way AWS does it.

`verify(handler, body, credentials, service, region)` rebuilds the canonical
request from what actually arrived — method, raw path, query string, the
headers the client says it signed, and the SHA-256 of the body received — and
recomputes the signature with the secret the access key maps to. It is
written from the SigV4 documentation and botocore's `SigV4Auth` (the non-S3
flavour: the path is normalized and each segment percent-encoded once more),
not from the client under test, and boto3's own signatures pass it, which is
what makes it an oracle and not an echo.

Returns None when the request is good, or a reason string when it is not.
"""
import datetime
import hashlib
import hmac
import posixpath
from urllib.parse import parse_qsl, quote, urlsplit

ALGORITHM = "AWS4-HMAC-SHA256"
MAX_SKEW = datetime.timedelta(minutes=15)


def _hmac(key, msg):
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _canonical_path(raw_path):
    path = raw_path or "/"
    normalized = posixpath.normpath(path)
    if path.endswith("/") and normalized != "/":
        normalized += "/"
    if normalized.startswith("//"):
        normalized = normalized[1:]
    return quote(normalized, safe="/~")


def _canonical_query(raw_query):
    pairs = parse_qsl(raw_query, keep_blank_values=True)
    enc = sorted(
        (quote(k, safe="-_.~"), quote(v, safe="-_.~")) for k, v in pairs)
    return "&".join("%s=%s" % kv for kv in enc)


def _parse_authorization(value):
    if not value.startswith(ALGORITHM + " "):
        return None
    out = {}
    for part in value[len(ALGORITHM) + 1:].split(","):
        part = part.strip()
        if "=" in part:
            k, v = part.split("=", 1)
            out[k.strip()] = v.strip()
    if not {"Credential", "SignedHeaders", "Signature"} <= set(out):
        return None
    return out


def verify(handler, body, credentials, service, region):
    """None if `handler`'s request carries a valid signature, else why not.

    `credentials` maps access key id -> secret access key.
    """
    auth = _parse_authorization(handler.headers.get("Authorization", ""))
    if auth is None:
        return "no SigV4 Authorization header"
    scope = auth["Credential"].split("/")
    if len(scope) != 5 or scope[4] != "aws4_request":
        return "malformed credential scope %r" % auth["Credential"]
    access_key, date_stamp, scope_region, scope_service, _ = scope
    if access_key not in credentials:
        return "unknown access key %r" % access_key
    if scope_service != service:
        return "signed for service %r, expected %r" % (scope_service, service)
    if scope_region != region:
        return "signed for region %r, expected %r" % (scope_region, region)

    amz_date = handler.headers.get("X-Amz-Date", "")
    try:
        when = datetime.datetime.strptime(amz_date, "%Y%m%dT%H%M%SZ").replace(
            tzinfo=datetime.timezone.utc)
    except ValueError:
        return "bad X-Amz-Date %r" % amz_date
    if not amz_date.startswith(date_stamp):
        return "X-Amz-Date does not match the credential scope date"
    now = datetime.datetime.now(datetime.timezone.utc)
    if abs(now - when) > MAX_SKEW:
        return "request time too skewed"

    signed = auth["SignedHeaders"].split(";")
    if "host" not in signed:
        return "host is not signed"
    if "x-amz-date" not in signed:
        return "x-amz-date is not signed"
    payload_hash = hashlib.sha256(body).hexdigest()
    sent_hash = handler.headers.get("X-Amz-Content-SHA256")
    if sent_hash is not None and sent_hash != payload_hash:
        return "x-amz-content-sha256 does not match the body"
    if handler.headers.get("X-Amz-Security-Token") and \
            "x-amz-security-token" not in signed:
        return "x-amz-security-token sent but not signed"

    canonical_headers = ""
    for name in signed:
        values = handler.headers.get_all(name)
        if values is None:
            return "signed header %r is missing" % name
        joined = ",".join(" ".join(v.split()) for v in values)
        canonical_headers += "%s:%s\n" % (name, joined)

    split = urlsplit(handler.path)
    canonical_request = "\n".join([
        handler.command,
        _canonical_path(split.path),
        _canonical_query(split.query),
        canonical_headers,
        auth["SignedHeaders"],
        payload_hash,
    ])
    string_to_sign = "\n".join([
        ALGORITHM,
        amz_date,
        "/".join(scope[1:]),
        hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
    ])
    key = _hmac(("AWS4" + credentials[access_key]).encode("utf-8"), date_stamp)
    key = _hmac(key, scope_region)
    key = _hmac(key, scope_service)
    key = _hmac(key, "aws4_request")
    expected = hmac.new(
        key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, auth["Signature"]):
        return "signature mismatch"
    return None
