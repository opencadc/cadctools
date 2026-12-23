# -*- coding: utf-8 -*-
"""AuthVO challenge/response client tests."""

import base64
import io
import os
import tempfile
import time

import pytest
import requests
from unittest.mock import Mock, patch

from cadcutils import exceptions
from cadcutils.net import auth, authvo, ws, wscapabilities


BASIC_CHALLENGE = 'Basic realm="Gormenghast"'
BEARER_LOGIN_CHALLENGE = (
    'ivoa_bearer standard_id="ivo://ivoa.net/sso#tls-with-password", '
    'access_url="https://ws.cadc-ccda.hia-iha.nrc-cnrc.gc.ca/ac/login"')
X509_CHALLENGES = (
    'Bearer, ivoa_x509, ivoa_x509 '
    'standard_id="ivo://ivoa.net/sso#BasicAA", '
    'access_url="https://xyz.example.net/cert/generate"')
BEARER_CHALLENGE = (
    'Bearer resource_metadata='
    '"https://vo.example.org/.well-known/oauth-protected-resource/tap/async/42"')
BEARER_EXPIRED = (
    'Bearer resource_metadata='
    '"https://vo.example.org/.well-known/oauth-protected-resource/tap/async/42", '
    'error="invalid_token", '
    'error_description="The access token expired"')

CAP_URL = 'https://example.org/tap/capabilities'
RELEASE_URL = 'https://example.org/data/release/table99.vot'
SIBLING_URL = 'https://example.org/data/release/image101.fits'
OTHER_URL = 'https://example.org/other/file'
TAP_CAP = 'https://ws.cadc-ccda.hia-iha.nrc-cnrc.gc.ca/tap/capabilities'
TAP_ASYNC = 'https://ws.cadc-ccda.hia-iha.nrc-cnrc.gc.ca/tap/async'
LOGIN_URL = 'https://ws.cadc-ccda.hia-iha.nrc-cnrc.gc.ca/ac/login'
LOGIN_TOKEN = 'cadc-sso-token'
PEM = '-----BEGIN CERTIFICATE-----\nMIIE\n-----END CERTIFICATE-----\n'


def _response(status, url, authenticate=None, body=b'', identity=None):
    response = requests.Response()
    response.status_code = status
    response.url = url
    response._content = body
    response.encoding = 'utf-8'
    if authenticate is not None:
        response.headers['WWW-Authenticate'] = authenticate
    if identity is not None:
        response.headers['X-VO-Authenticated'] = identity
    return response


def _subject(username='gertrude'):
    subject = auth.Subject(username=username)
    subject.get_auth = Mock(return_value=(username, 'xxxx'))
    return subject


def _handler(subject=None):
    subject = subject or _subject()
    handler = authvo.AuthHandler(subject, verify=True)
    session = ws.RetrySession(retry=False)
    session.trust_env = False
    handler.attach(session)
    session.auth_handler = handler
    return session, handler


class _LoginSession(object):
    def __init__(self):
        self.trust_env = True
        self.posts = []
        self.gets = []

    def post(self, url, data=None, verify=True, timeout=None):
        self.posts.append((url, data, verify))
        response = _response(200, url, body=LOGIN_TOKEN.encode('utf-8'))
        response.headers['x-vo-bearer'] = LOGIN_TOKEN
        return response

    def get(self, url, auth=None, verify=True, timeout=None):
        self.gets.append((url, auth, verify))
        response = _response(200, url, body=PEM.encode('utf-8'))
        response.headers['Content-Type'] = 'application/x-pem-file'
        return response

    def close(self):
        pass


def test_parse_draft_challenges():
    basic = authvo.parse_www_authenticate(BASIC_CHALLENGE)
    assert len(basic) == 1
    assert basic[0].scheme == 'basic'
    assert basic[0].param('realm') == 'Gormenghast'

    login = authvo.parse_www_authenticate(BEARER_LOGIN_CHALLENGE)
    assert login[0].scheme == 'ivoa_bearer'
    assert login[0].param('standard_id') == \
        'ivo://ivoa.net/sso#tls-with-password'
    assert login[0].param('access_url') == LOGIN_URL

    multi = authvo.parse_www_authenticate(X509_CHALLENGES)
    assert [item.scheme for item in multi] == ['bearer', 'ivoa_x509', 'ivoa_x509']
    assert multi[2].param('standard_id') == 'ivo://ivoa.net/sso#BasicAA'
    assert multi[2].param('access_url') == \
        'https://xyz.example.net/cert/generate'

    # Separate header lines, as in the certificate example.
    class Multi(dict):
        def getlist(self, key):
            return ['Bearer', 'ivoa_x509',
                    'ivoa_x509 standard_id="ivo://ivoa.net/sso#BasicAA", '
                    'access_url="https://xyz.example.net/cert/generate"']

    listed = authvo.parse_www_authenticate(Multi())
    assert [item.scheme for item in listed] == ['bearer', 'ivoa_x509', 'ivoa_x509']

    expired = authvo.parse_www_authenticate(BEARER_EXPIRED)
    assert expired[0].param('error') == 'invalid_token'
    assert expired[0].param('error_description') == 'The access token expired'
    assert 'oauth-protected-resource' in expired[0].param('resource_metadata')


def test_reactive_basic_then_proactive_sibling():
    session, handler = _handler()
    calls = []

    def fake_send(self, request, **kwargs):
        calls.append((request.url, request.headers.get('Authorization')))
        if len(calls) == 1:
            return _response(401, request.url, BASIC_CHALLENGE)
        return _response(200, request.url, identity='gertrude')

    with patch('cadcutils.net.ws.Session.send', fake_send):
        response = session.get(RELEASE_URL)
        assert response.status_code == 200
        sibling = session.get(SIBLING_URL)
        assert sibling.status_code == 200
        other = session.get(OTHER_URL)

    assert calls[0][1] is None
    assert calls[1][1].startswith('Basic ')
    assert calls[2][1].startswith('Basic ')
    assert calls[3][1] is None
    assert other.status_code == 200
    handler.subject.get_auth.assert_called_with('Gormenghast')


def test_second_challenge_is_not_negotiated_again():
    session, _handler_obj = _handler()
    calls = []

    def fake_send(self, request, **kwargs):
        calls.append(request.url)
        return _response(401, request.url, BASIC_CHALLENGE)

    with patch('cadcutils.net.ws.Session.send', fake_send):
        with pytest.raises(exceptions.UnauthorizedException):
            session.get(RELEASE_URL)
    assert len(calls) == 2


def test_preemptive_ivoa_bearer_login_trusts_configured_domains():
    subject = _subject()
    session, handler = _handler(subject)
    login = _LoginSession()
    seen = []

    def fake_send(self, request, **kwargs):
        seen.append((
            request.url,
            request.headers.get('Authorization'),
            request.headers.get('Cookie')))
        if request.url == TAP_CAP:
            return _response(200, request.url, BEARER_LOGIN_CHALLENGE)
        return _response(200, request.url, identity='gertrude')

    with patch('cadcutils.net.authvo.requests.Session', return_value=login), \
            patch('cadcutils.net.ws.Session.send', fake_send):
        probe = session.head(TAP_CAP)
        handler.consider_optional(probe)
        session.get(TAP_ASYNC)
        session.get('https://www.canfar.net/tap/sync')
        session.get('https://example.org/tap/sync')

    assert login.posts
    assert login.posts[0][0] == LOGIN_URL
    assert login.posts[0][1] == {'username': 'gertrude', 'password': 'xxxx'}
    assert seen[0][0] == TAP_CAP
    assert seen[0][1] is None
    assert seen[0][2] is None
    assert seen[1][1] == 'Bearer ' + LOGIN_TOKEN
    assert seen[1][2] is None
    assert seen[2][1] == 'Bearer ' + LOGIN_TOKEN
    assert seen[3][1] is None
    assert subject.cookies == []
    assert subject.token is None


def test_reactive_ivoa_bearer_login_retries_with_authorization():
    session, _handler_obj = _handler()
    login = _LoginSession()
    calls = []

    def fake_send(self, request, **kwargs):
        calls.append(request.headers.get('Authorization'))
        if len(calls) == 1:
            return _response(401, request.url, BEARER_LOGIN_CHALLENGE)
        return _response(200, request.url, identity='gertrude')

    with patch('cadcutils.net.authvo.requests.Session', return_value=login), \
            patch('cadcutils.net.ws.Session.send', fake_send):
        response = session.get(TAP_ASYNC)

    assert response.status_code == 200
    assert login.posts[0][0] == LOGIN_URL
    assert calls == [None, 'Bearer ' + LOGIN_TOKEN]


def test_ivoa_bearer_login_without_token_header_fails():
    session, _handler_obj = _handler()
    login = _LoginSession()
    login.post = lambda url, data=None, verify=True, timeout=None: _response(
        200, url, body=b'OK')
    calls = []

    def fake_send(self, request, **kwargs):
        calls.append(request.url)
        return _response(401, request.url, BEARER_LOGIN_CHALLENGE)

    with patch('cadcutils.net.authvo.requests.Session', return_value=login), \
            patch('cadcutils.net.ws.Session.send', fake_send):
        with pytest.raises(exceptions.UnauthorizedException):
            session.get(TAP_ASYNC)
    assert calls == [TAP_ASYNC]


def _signed_token(expiry_offset):
    expiry_ms = int((time.time() + expiry_offset) * 1000)
    payload = 'expirytime={}&userid=gertrude&signature=abc'.format(expiry_ms)
    return base64.b64encode(payload.encode('utf-8')).decode('ascii')


def test_unexpired_login_token_is_reused_without_another_login():
    subject = _subject()
    token = _signed_token(3600)
    subject._login_token = token
    subject._login_token_expiry = authvo._login_token_expiry(token)
    session, _handler_obj = _handler(subject)
    login = _LoginSession()
    seen = []

    def fake_send(self, request, **kwargs):
        seen.append(request.headers.get('Authorization'))
        return _response(200, request.url, identity='gertrude')

    with patch('cadcutils.net.authvo.requests.Session', return_value=login), \
            patch('cadcutils.net.ws.Session.send', fake_send):
        session.get(TAP_ASYNC)
        session.get('https://www.canfar.net/tap/sync')

    second, _second_handler = _handler(subject)
    with patch('cadcutils.net.authvo.requests.Session', return_value=login), \
            patch('cadcutils.net.ws.Session.send', fake_send):
        second.get(TAP_ASYNC)

    assert login.posts == []
    assert seen == ['Bearer ' + token, 'Bearer ' + token, 'Bearer ' + token]


def test_expired_login_token_is_not_reused():
    subject = _subject()
    expired = _signed_token(-60)
    subject._login_token = expired
    subject._login_token_expiry = authvo._login_token_expiry(expired)
    session, _handler_obj = _handler(subject)
    login = _LoginSession()
    calls = []

    def fake_send(self, request, **kwargs):
        calls.append(request.headers.get('Authorization'))
        if request.headers.get('Authorization') is None:
            return _response(401, request.url, BEARER_LOGIN_CHALLENGE)
        return _response(200, request.url, identity='gertrude')

    with patch('cadcutils.net.authvo.requests.Session', return_value=login), \
            patch('cadcutils.net.ws.Session.send', fake_send):
        response = session.get(TAP_ASYNC)

    assert response.status_code == 200
    assert login.posts
    assert login.posts[0][0] == LOGIN_URL
    assert calls[0] is None
    assert calls[1] == 'Bearer ' + LOGIN_TOKEN
    assert subject._login_token == LOGIN_TOKEN


def test_rejected_login_token_triggers_a_new_login():
    subject = _subject()
    token = _signed_token(3600)
    subject._login_token = token
    subject._login_token_expiry = authvo._login_token_expiry(token)
    session, _handler_obj = _handler(subject)
    login = _LoginSession()
    calls = []

    def fake_send(self, request, **kwargs):
        calls.append(request.headers.get('Authorization'))
        if request.headers.get('Authorization') == 'Bearer ' + token:
            return _response(401, request.url, BEARER_LOGIN_CHALLENGE)
        if request.headers.get('Authorization') is None:
            return _response(401, request.url, BEARER_LOGIN_CHALLENGE)
        return _response(200, request.url, identity='gertrude')

    with patch('cadcutils.net.authvo.requests.Session', return_value=login), \
            patch('cadcutils.net.ws.Session.send', fake_send):
        response = session.get(TAP_ASYNC)

    assert response.status_code == 200
    assert login.posts
    assert calls == ['Bearer ' + token, 'Bearer ' + LOGIN_TOKEN]


def test_netrc_lookup_falls_back_to_parent_domain():
    subject = auth.Subject()
    subject._netrc = True
    subject._hosts_auth = {'canfar.net': ('gertrude', 'xxxx')}
    handler = authvo.AuthHandler(subject, verify=True)
    creds = handler._credentials(
        None, 'https://cadc-west-01.canfar.net/ac/login')
    assert creds == ('gertrude', 'xxxx')
    missing = handler._credentials(None, 'https://example.org/ac/login')
    assert missing is None


def test_trusted_bearer_domains_match_subdomains_only():
    domains = authvo.TRUSTED_BEARER_DOMAINS
    assert authvo._host_in_domains('https://www.canfar.net/tap', domains)
    assert authvo._host_in_domains(
        'https://ws.cadc-ccda.hia-iha.nrc-cnrc.gc.ca/tap', domains)
    assert not authvo._host_in_domains('https://notcanfar.net/tap', domains)
    assert not authvo._host_in_domains('https://example.org/tap', domains)


def test_mandatory_basic_on_probe_is_reused_for_document():
    session, _handler_obj = _handler()
    calls = []

    def fake_send(self, request, **kwargs):
        calls.append((request.method, request.headers.get('Authorization')))
        if len(calls) == 1:
            return _response(401, request.url, BASIC_CHALLENGE)
        return _response(
            200, request.url, body=b'<capabilities/>', identity='gertrude')

    with patch('cadcutils.net.ws.Session.send', fake_send):
        probe = session.head(CAP_URL)
        assert probe.status_code == 200
        document = session.get(CAP_URL)
        assert document.status_code == 200

    assert calls[0] == ('HEAD', None)
    assert calls[1][0] == 'HEAD' and calls[1][1].startswith('Basic ')
    assert calls[2][0] == 'GET' and calls[2][1].startswith('Basic ')


def test_existing_certificate_is_presented_on_retry():
    descriptor, cert_path = tempfile.mkstemp(suffix='.pem')
    os.close(descriptor)
    try:
        subject = auth.Subject(certificate=cert_path)
        session, _handler_obj = _handler(subject)
        certs = []

        def fake_send(self, request, **kwargs):
            certs.append(kwargs.get('cert'))
            if len(certs) == 1:
                return _response(401, 'https://abc.example.net/tap/async',
                                 'ivoa_x509')
            return _response(200, request.url, identity='gertrude')

        with patch('cadcutils.net.ws.Session.send', fake_send):
            response = session.get('https://abc.example.net/tap/async')
        assert response.status_code == 200
        # A certificate the caller already holds is sent on the first request
        # and again after the ivoa_x509 challenge.
        assert certs == [(cert_path, cert_path), (cert_path, cert_path)]
    finally:
        os.remove(cert_path)


def test_x509_access_url_stores_returned_pem():
    subject = _subject()
    session, handler = _handler(subject)
    login = _LoginSession()
    certs = []

    def fake_send(self, request, **kwargs):
        certs.append(kwargs.get('cert'))
        if len(certs) == 1:
            return _response(
                401, 'https://abc.example.net/tap/async', X509_CHALLENGES)
        return _response(200, request.url, identity='gertrude')

    with patch('cadcutils.net.authvo.requests.Session', return_value=login), \
            patch('cadcutils.net.ws.Session.send', fake_send):
        response = session.get('https://abc.example.net/tap/async')

    assert response.status_code == 200
    assert login.gets
    assert login.gets[0][0] == 'https://xyz.example.net/cert/generate'
    assert login.gets[0][1] == ('gertrude', 'xxxx')
    assert certs[1][0] == handler.subject.certificate
    with open(handler.subject.certificate) as pem_file:
        assert '-----BEGIN CERTIFICATE-----' in pem_file.read()
    os.remove(handler.subject.certificate)


def test_bearer_token_is_presented_and_metadata_is_not_fetched():
    subject = auth.Subject(token='SlAV32hkKG')
    session, _handler_obj = _handler(subject)
    urls = []
    login_created = []

    def fake_send(self, request, **kwargs):
        urls.append(request.url)
        if len(urls) == 1:
            assert request.headers['Authorization'] == 'Bearer SlAV32hkKG'
            return _response(401, request.url, BEARER_CHALLENGE)
        assert request.headers['Authorization'] == 'Bearer SlAV32hkKG'
        return _response(200, request.url, identity='gertrude')

    def forbid_login(*args, **kwargs):
        login_created.append(True)
        raise AssertionError('bearer presentation must not open a login session')

    with patch('cadcutils.net.authvo.requests.Session', forbid_login), \
            patch('cadcutils.net.ws.Session.send', fake_send):
        response = session.get(
            'https://vo.example.org/tap/async/42')
    assert response.status_code == 200
    assert login_created == []
    assert not any('oauth-protected-resource' in url for url in urls)


def test_bearer_without_token_fails():
    session, _handler_obj = _handler()
    calls = []

    def fake_send(self, request, **kwargs):
        calls.append(request.url)
        return _response(401, request.url, BEARER_CHALLENGE)

    with patch('cadcutils.net.ws.Session.send', fake_send):
        with pytest.raises(exceptions.UnauthorizedException):
            session.get('https://vo.example.org/tap/async/42')
    assert len(calls) == 1


def test_invalid_bearer_token_is_not_refreshed():
    subject = auth.Subject(token='SlAV32hkKG')
    session, _handler_obj = _handler(subject)
    calls = []

    def fake_send(self, request, **kwargs):
        calls.append(request.headers.get('Authorization'))
        return _response(401, request.url, BEARER_EXPIRED)

    with patch('cadcutils.net.authvo.requests.Session',
               Mock(side_effect=AssertionError('no token refresh'))), \
            patch('cadcutils.net.ws.Session.send', fake_send):
        with pytest.raises(exceptions.UnauthorizedException):
            session.get('https://vo.example.org/tap/async/42')
    assert calls == ['Bearer SlAV32hkKG']


def test_seekable_body_is_rewound_for_the_authenticated_retry():
    session, _handler_obj = _handler()
    seen = []

    def fake_send(self, request, **kwargs):
        seen.append(request.body.read())
        if len(seen) == 1:
            return _response(401, RELEASE_URL, BASIC_CHALLENGE)
        return _response(200, RELEASE_URL, identity='gertrude')

    request = session.prepare_request(requests.Request('PUT', RELEASE_URL))
    request.body = io.BytesIO(b'hello')
    with patch('cadcutils.net.ws.Session.send', fake_send):
        response = session.send(request)
    assert response.status_code == 200
    assert seen == [b'hello', b'hello']


def test_unseekable_body_is_not_retried():
    session, _handler_obj = _handler()
    calls = []

    class Once(object):
        def read(self, amount=-1):
            return b'payload'

    def fake_send(self, request, **kwargs):
        calls.append(request.url)
        return _response(401, request.url, BASIC_CHALLENGE)

    request = session.prepare_request(requests.Request('PUT', RELEASE_URL))
    request.body = Once()
    with patch('cadcutils.net.ws.Session.send', fake_send):
        with pytest.raises(exceptions.UnauthorizedException):
            session.send(request)
    assert calls == [RELEASE_URL]


@patch('cadcutils.net.ws.WsCapabilities')
@patch('cadcutils.net.auth.os.path.isfile', Mock(return_value=True))
def test_vosi_client_probes_capabilities_before_the_service_call(caps_mock):
    caps_mock.return_value._get_capability_url.return_value = TAP_CAP
    caps_mock.return_value.get_access_url.return_value = \
        'https://ws.cadc-ccda.hia-iha.nrc-cnrc.gc.ca/tap'
    subject = _subject()
    client = ws.BaseWsClient('ivo://example/tap', subject, 'Test')
    login = _LoginSession()
    calls = []

    def fake_send(self, request, **kwargs):
        calls.append((
            request.method, request.url, request.headers.get('Authorization')))
        if request.url == TAP_CAP:
            return _response(200, request.url, BEARER_LOGIN_CHALLENGE)
        return _response(200, request.url, identity='gertrude')

    with patch('cadcutils.net.authvo.requests.Session', return_value=login), \
            patch('cadcutils.net.ws.Session.send', fake_send):
        client.get(TAP_ASYNC)

    assert calls[0][0] == 'HEAD'
    assert calls[0][1] == TAP_CAP
    assert calls[0][2] is None
    assert login.posts
    assert calls[-1][0] == 'GET'
    assert calls[-1][1] == TAP_ASYNC
    assert calls[-1][2] == 'Bearer ' + LOGIN_TOKEN


@patch('cadcutils.net.ws.WsCapabilities')
def test_capabilities_head_405_falls_back_to_get(caps_mock):
    caps_mock.return_value._get_capability_url.return_value = CAP_URL
    caps_mock.return_value.get_access_url.return_value = 'https://example.org/tap'
    client = ws.BaseWsClient('ivo://example/tap', _subject(), 'Test')
    calls = []

    def fake_send(self, request, **kwargs):
        calls.append((request.method, request.url))
        if request.method == 'HEAD':
            return _response(405, request.url)
        return _response(200, request.url)

    with patch('cadcutils.net.ws.Session.send', fake_send):
        client.get('https://example.org/tap/sync')
    assert ('HEAD', CAP_URL) in calls
    assert ('GET', CAP_URL) in calls


@patch('cadcutils.net.ws.WsCapabilities')
def test_anonymous_client_does_not_probe(caps_mock):
    caps_mock.return_value.get_access_url.return_value = 'https://example.org/tap'
    client = ws.BaseWsClient('ivo://example/tap', auth.Subject(), 'Test')
    with patch.object(ws.RetrySession, 'head') as head_mock, \
            patch.object(ws.RetrySession, 'get',
                         return_value=_response(200, 'https://example.org/tap')):
        client.get('https://example.org/tap')
    head_mock.assert_not_called()
    caps_mock.return_value._get_capability_url.assert_not_called()


def test_capabilities_url_ignores_security_method():
    reader = wscapabilities.CapabilitiesReader()
    document = (
        '<capabilities xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">'
        '<capability standardID="ivo://provider/service">'
        '<interface xsi:type="vs:ParamHTTP">'
        '<accessURL>http://example.org/pub</accessURL>'
        '</interface>'
        '<interface xsi:type="vs:ParamHTTP">'
        '<accessURL>https://example.org/auth</accessURL>'
        '<securityMethod standardID="ivo://ivoa.net/sso#BasicAA"/>'
        '</interface></capability></capabilities>')
    caps = reader.parsexml(document)
    assert caps.get_access_url('ivo://provider/service') == \
        'http://example.org/pub'

    secured = (
        '<capabilities xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">'
        '<capability standardID="ivo://provider/service">'
        '<interface xsi:type="vs:ParamHTTP">'
        '<accessURL>http://example.org/auth</accessURL>'
        '<securityMethod standardID="ivo://ivoa.net/sso#BasicAA"/>'
        '</interface></capability></capabilities>')
    caps = reader.parsexml(secured)
    assert caps.get_access_url('ivo://provider/service') == \
        'http://example.org/auth'
