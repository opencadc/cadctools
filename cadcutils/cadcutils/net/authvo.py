# -*- coding: utf-8 -*-

# ***********************************************************************
# ******************  CANADIAN ASTRONOMY DATA CENTRE  *******************
# *************  CENTRE CANADIEN DE DONNÉES ASTRONOMIQUES  **************
#
#  (c) 2026.                            (c) 2026.
#  Government of Canada                 Gouvernement du Canada
#  National Research Council            Conseil national de recherches
#  Ottawa, Canada, K1A 0R6              Ottawa, Canada, K1A 0R6
#  All rights reserved                  Tous droits réservés
#
#  NRC disclaims any warranties,        Le CNRC dénie toute garantie
#  expressed, implied, or               énoncée, implicite ou légale,
#  statutory, of any kind with          de quelque nature que ce
#  respect to the software,             soit, concernant le logiciel,
#  including without limitation         y compris sans restriction
#  any warranty of merchantability      toute garantie de valeur
#  or fitness for a particular          marchande ou de pertinence
#  purpose. NRC shall not be            pour un usage particulier.
#  liable in any event for any          Le CNRC ne pourra en aucun cas
#  damages, whether direct or           être tenu responsable de tout
#  indirect, special or general,        dommage, direct ou indirect,
#  consequential or incidental,         particulier ou général,
#  arising from the use of the          accessoire ou fortuit, résultant
#  software.  Neither the name          de l'utilisation du logiciel. Ni
#  of the National Research             le nom du Conseil National de
#  Council of Canada nor the            Recherches du Canada ni les noms
#  names of its contributors may        de ses  participants ne peuvent
#  be used to endorse or promote        être utilisés pour approuver ou
#  products derived from this           promouvoir les produits dérivés
#  software without specific prior      de ce logiciel sans autorisation
#  written permission.                  préalable et particulière
#                                       par écrit.
#
#  This file is part of the             Ce fichier fait partie du projet
#  OpenCADC project.                    OpenCADC.
#
#  OpenCADC is free software:           OpenCADC est un logiciel libre ;
#  you can redistribute it and/or       vous pouvez le redistribuer ou le
#  modify it under the terms of         modifier suivant les termes de
#  the GNU Affero General Public        la “GNU Affero General Public
#  License as published by the          License” telle que publiée
#  Free Software Foundation,            par la Free Software Foundation
#  either version 3 of the              : soit la version 3 de cette
#  License, or (at your option)         licence, soit (à votre gré)
#  any later version.                   toute version ultérieure.
#
#  OpenCADC is distributed in the       OpenCADC est distribué
#  hope that it will be useful,         dans l’espoir qu’il vous
#  but WITHOUT ANY WARRANTY;            sera utile, mais SANS AUCUNE
#  without even the implied             GARANTIE : sans même la garantie
#  warranty of MERCHANTABILITY          implicite de COMMERCIALISABILITÉ
#  or FITNESS FOR A PARTICULAR          ni d’ADÉQUATION À UN OBJECTIF
#  PURPOSE.  See the GNU Affero         PARTICULIER. Consultez la Licence
#  General Public License for           Générale Publique GNU Affero
#  more details.                        pour plus de détails.
#
#  You should have received             Vous devriez avoir reçu une
#  a copy of the GNU Affero             copie de la Licence Générale
#  General Public License along         Publique GNU Affero avec
#  with OpenCADC.  If not, see          OpenCADC ; si ce n’est
#  <http://www.gnu.org/licenses/>.      pas le cas, consultez :
#                                       <http://www.gnu.org/licenses/>.
#
#
# ***********************************************************************

"""
AuthVO challenge/response authentication.

Services advertise authentication with WWW-Authenticate challenges. This
module parses those challenges, obtains a permit the subject can already
satisfy, and caches the permit with its authentication domain. A bearer
token already held by the subject is presented as Authorization: Bearer.
Username and password login uses the ivoa_bearer challenge: the login
response carries the token in the x-vo-bearer header, and later requests
send it as Authorization: Bearer only to hosts in the trusted domains.
The login token is kept on the subject and reused until it expires.
"""

import base64
import json
import logging
import os
import re
import tempfile
import time
from urllib.parse import urlparse

import requests

logger = logging.getLogger(__name__)

STD_BASIC_AA = 'ivo://ivoa.net/sso#BasicAA'
STD_TLS_WITH_PASSWORD = 'ivo://ivoa.net/sso#tls-with-password'

# Hosts in these domains may receive a bearer token obtained by password login.
TRUSTED_BEARER_DOMAINS = (
    'canfar.net',
    'cadc-ccda.hia-iha.nrc-cnrc.gc.ca',
)

_TOKEN_RE = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
_AUTHENTICATED_HEADER = 'X-VO-Authenticated'
_VO_BEARER_HEADER = 'x-vo-bearer'


class Challenge(object):
    """One WWW-Authenticate challenge."""

    def __init__(self, scheme, params):
        self.scheme = scheme.lower()
        self.params = dict(params or {})

    def param(self, name):
        return self.params.get(name.lower())


class _Permit(object):
    def __init__(self, kind):
        self.kind = kind


class _BasicPermit(_Permit):
    def __init__(self, origin, directory, header):
        super(_BasicPermit, self).__init__('basic')
        self.origin = origin
        self.directory = directory
        self.header = header

    def matches(self, url):
        if _origin(url) != self.origin:
            return False
        return _directory(url).startswith(self.directory)


class _CertPermit(_Permit):
    def __init__(self, origin, path):
        super(_CertPermit, self).__init__('cert')
        self.origin = origin
        self.path = path

    def matches(self, url):
        return _origin(url) == self.origin


class _BearerPermit(_Permit):
    def __init__(self, header, domains=None):
        super(_BearerPermit, self).__init__('bearer')
        self.header = header
        # None means a caller-supplied token, which is not domain-scoped here.
        self.domains = domains

    def matches(self, url):
        if self.domains is None:
            return True
        return _host_in_domains(url, self.domains)


def parse_www_authenticate(headers):
    """
    Parse WWW-Authenticate challenges from a header value, a list of values,
    or a response header mapping. Scheme names are returned in lower case.
    """
    values = _header_values(headers)
    challenges = []
    for value in values:
        challenges.extend(_parse_header_value(value))
    return challenges


def _header_values(headers):
    if headers is None:
        return []
    if isinstance(headers, str):
        return [headers]
    if isinstance(headers, (list, tuple)):
        return [value for value in headers if value]
    getter = getattr(headers, 'getlist', None)
    if callable(getter):
        listed = list(getter('WWW-Authenticate') or [])
        if listed:
            return listed
    try:
        raw = headers.get('WWW-Authenticate')
    except Exception:
        raw = None
    if not raw or not isinstance(raw, str):
        return []
    return [raw]


def _parse_header_value(value):
    challenges = []
    index = 0
    length = len(value)
    while index < length:
        index = _skip_ws(value, index)
        if index < length and value[index] == ',':
            index += 1
            continue
        if index >= length:
            break
        scheme_match = _TOKEN_RE.match(value, index)
        if not scheme_match:
            break
        scheme = scheme_match.group(0)
        index = scheme_match.end()
        params = {}
        while True:
            index = _skip_ws(value, index)
            if index >= length:
                break
            if value[index] == ',':
                lookahead = _skip_ws(value, index + 1)
                token_match = _TOKEN_RE.match(value, lookahead)
                if token_match:
                    after = _skip_ws(value, token_match.end())
                    if after < length and value[after] == '=':
                        index = lookahead
                    else:
                        break
                else:
                    index = lookahead
                    continue
            token_match = _TOKEN_RE.match(value, index)
            if not token_match:
                break
            after = _skip_ws(value, token_match.end())
            if after < length and value[after] == '=':
                key = token_match.group(0).lower()
                after = _skip_ws(value, after + 1)
                if after < length and value[after] == '"':
                    param_value, index = _read_quoted(value, after)
                else:
                    end = after
                    while end < length and value[end] not in ' \t,':
                        end += 1
                    param_value = value[after:end]
                    index = end
                params[key] = param_value
            else:
                # token68, unused by the schemes this client supports
                end = index
                while end < length and value[end] != ',':
                    end += 1
                index = end
                break
        challenges.append(Challenge(scheme, params))
    return challenges


def _skip_ws(value, index):
    while index < len(value) and value[index] in ' \t':
        index += 1
    return index


def _read_quoted(value, index):
    if value[index] != '"':
        raise ValueError('expected quoted string in WWW-Authenticate')
    index += 1
    chars = []
    while index < len(value):
        char = value[index]
        if char == '\\' and index + 1 < len(value):
            chars.append(value[index + 1])
            index += 2
            continue
        if char == '"':
            return ''.join(chars), index + 1
        chars.append(char)
        index += 1
    raise ValueError('unterminated quoted string in WWW-Authenticate')


def _origin(url):
    parts = urlparse(url)
    scheme = (parts.scheme or '').lower()
    host = (parts.hostname or '').lower()
    if parts.port:
        port = parts.port
    elif scheme == 'https':
        port = 443
    elif scheme == 'http':
        port = 80
    else:
        port = parts.port
    return (scheme, host, port)


def _directory(url):
    """RFC 7617 protection-space directory for a request URL."""
    path = urlparse(url).path or '/'
    if not path.startswith('/'):
        path = '/' + path
    if path.endswith('/'):
        return path
    slash = path.rfind('/')
    return path[:slash + 1]


def _netrc_keys(host, realm):
    """Host names to try in netrc, including parent domains of the login host."""
    keys = []
    for value in (host, realm):
        if value and value not in keys:
            keys.append(value)
    if host:
        parts = host.lower().split('.')
        for index in range(1, len(parts) - 1):
            parent = '.'.join(parts[index:])
            if parent not in keys:
                keys.append(parent)
    return keys


def _host_in_domains(url, domains):
    host = (urlparse(url).hostname or '').lower()
    if not host:
        return False
    for domain in domains:
        trusted = (domain or '').lower().lstrip('.')
        if not trusted:
            continue
        if host == trusted or host.endswith('.' + trusted):
            return True
    return False


def _bearer_header(token):
    stripped = token.strip()
    if stripped.lower().startswith('bearer '):
        return stripped
    return 'Bearer ' + stripped


def _basic_header(username, password):
    try:
        raw = '{}:{}'.format(username, password).encode('latin-1')
    except UnicodeEncodeError:
        raw = '{}:{}'.format(username, password).encode('utf-8')
    return 'Basic ' + base64.b64encode(raw).decode('ascii')


def _is_https(url):
    return urlparse(url).scheme == 'https'


class AuthHandler(object):
    """
    Chooses an AuthVO challenge the subject can satisfy and applies the
    resulting permit to later requests in that permit's domain.
    """

    def __init__(self, subject, verify=True):
        self.subject = subject
        self.verify = verify
        self.session = None
        self._permits = []

    def attach(self, session):
        """Remember the client session and load cookies the subject already holds."""
        self.session = session
        for cookie in self.subject.cookies:
            session.cookies.set_cookie(requests.cookies.create_cookie(
                domain=cookie.domain,
                name=cookie.name,
                value=cookie.value,
                path=getattr(cookie, 'path', '/') or '/'))
        self._restore_login_token()

    def should_probe(self):
        """True when the subject has credentials worth a capabilities probe."""
        subject = self.subject
        if subject.token or subject.certificate or subject.username:
            return True
        if subject.netrc not in (False, None):
            return True
        if subject.cookies:
            return True
        return False

    def prepare(self, request):
        """
        Attach the permit for this request.

        :return: client certificate path to use, or None to send no certificate
        """
        self._restore_login_token()
        permit = self._matching_permit(request.url)
        if permit is not None:
            return self._apply_permit(request, permit)
        self._clear_authorization(request)
        if self.subject.token:
            self._clear_cookie(request)
            request.headers['Authorization'] = _bearer_header(self.subject.token)
            return None
        if self.subject.certificate:
            self._clear_cookie(request)
            return self.subject.certificate
        return None

    def negotiate(self, response, request):
        """
        Satisfy one challenge on a 401 or 403 response.

        :return: True when the request should be retried with a new permit
        """
        self.note_identity(response)
        try:
            challenges = parse_www_authenticate(
                getattr(response, 'headers', None))
        except Exception:
            logger.debug('Could not parse WWW-Authenticate', exc_info=True)
            return False
        choice = self.select_challenge(challenges, request)
        if choice is None:
            return False
        challenge_url = getattr(response, 'url', None) or request.url
        try:
            return self._acquire(choice, challenge_url, request)
        except Exception:
            logger.debug('AuthVO authentication failed', exc_info=True)
            return False

    def consider_optional(self, response):
        """
        Negotiate a challenge carried on a successful capabilities response.
        Failure leaves the client anonymous for later reactive requests.
        """
        self.note_identity(response)
        status = getattr(response, 'status_code', None)
        if status != 200:
            return
        url = getattr(response, 'url', None)
        self._restore_login_token()
        if url and self._matching_permit(url) is not None:
            return
        try:
            challenges = parse_www_authenticate(
                getattr(response, 'headers', None))
        except Exception:
            logger.debug('Could not parse WWW-Authenticate', exc_info=True)
            return
        choice = self.select_challenge(challenges)
        if choice is None or not url:
            return
        try:
            self._acquire(choice, url)
        except Exception:
            logger.debug('Optional AuthVO authentication failed', exc_info=True)

    def note_identity(self, response):
        status = getattr(response, 'status_code', None)
        headers = getattr(response, 'headers', None)
        if not isinstance(status, int) or headers is None:
            return
        try:
            identity = headers.get(_AUTHENTICATED_HEADER)
        except Exception:
            return
        if identity:
            logger.debug('%s: %s', _AUTHENTICATED_HEADER, identity)

    def select_challenge(self, challenges, request=None):
        """
        Pick the first scheme the subject can satisfy.

        Priority matches the historical session setup: bearer token, then an
        existing certificate, then ivoa_bearer login, then HTTP Basic, then
        obtaining a certificate from an ivoa_x509 access URL.
        """
        if not challenges:
            return None
        grouped = {}
        for challenge in challenges:
            grouped.setdefault(challenge.scheme, []).append(challenge)

        if self.subject.token and 'bearer' in grouped:
            usable = [item for item in grouped['bearer']
                      if not item.param('error')]
            if usable:
                return usable[0]
        cached = self._cached_login_token()
        if cached and not self._request_sent_token(request, cached):
            if 'bearer' in grouped:
                usable = [item for item in grouped['bearer']
                          if not item.param('error')]
                if usable:
                    return usable[0]
            login = self._login_challenge(grouped.get('ivoa_bearer', []))
            if login is not None:
                return login
        if self.subject.certificate and 'ivoa_x509' in grouped:
            return grouped['ivoa_x509'][0]
        if self._can_attempt_login():
            login = self._login_challenge(grouped.get('ivoa_bearer', []))
            if login is not None:
                return login
            if 'basic' in grouped:
                return grouped['basic'][0]
            if not self.subject.certificate:
                return self._login_challenge(grouped.get('ivoa_x509', []))
        return None

    def _login_challenge(self, challenges):
        for challenge in challenges:
            standard_id = challenge.param('standard_id')
            access_url = challenge.param('access_url')
            if not access_url or not _is_https(access_url):
                continue
            if standard_id in (STD_BASIC_AA, STD_TLS_WITH_PASSWORD):
                return challenge
        return None

    def _can_attempt_login(self):
        if self.subject.username:
            return True
        return self.subject.netrc not in (False, None)

    def _acquire(self, challenge, challenge_url, request=None):
        scheme = challenge.scheme
        if scheme == 'bearer':
            if challenge.param('error'):
                return False
            if self.subject.token:
                self._replace('bearer', _BearerPermit(
                    _bearer_header(self.subject.token)))
                return True
            return self._reuse_login_token(request)
        if scheme == 'ivoa_x509' and self.subject.certificate:
            self._remember_certificate(
                _origin(challenge_url), self.subject.certificate)
            return True
        if scheme == 'ivoa_bearer':
            if self._reuse_login_token(request):
                return True
            return self._acquire_bearer(challenge)
        if scheme == 'basic':
            return self._acquire_basic(challenge, challenge_url)
        if scheme == 'ivoa_x509':
            return self._acquire_certificate(challenge, challenge_url)
        return False

    def _acquire_bearer(self, challenge):
        response = self._exchange_credentials(
            challenge.param('access_url'), challenge.param('standard_id'))
        if response is None or response.status_code != 200:
            return False
        token = _response_bearer_token(response)
        if not token:
            logger.debug('ivoa_bearer login returned no x-vo-bearer token')
            return False
        self._store_login_token(token)
        return True

    def _acquire_basic(self, challenge, challenge_url):
        creds = self._credentials(challenge.param('realm'), challenge_url)
        if not creds:
            return False
        header = _basic_header(creds[0], creds[1])
        permit = _BasicPermit(
            _origin(challenge_url), _directory(challenge_url), header)
        self._permits = [item for item in self._permits
                         if not (item.kind == 'basic' and
                                 item.origin == permit.origin and
                                 item.directory == permit.directory)]
        self._permits.append(permit)
        return True

    def _acquire_certificate(self, challenge, challenge_url):
        response = self._exchange_credentials(
            challenge.param('access_url'), challenge.param('standard_id'))
        if response is None or response.status_code != 200:
            return False
        body = response.text or ''
        if '-----BEGIN' not in body:
            logger.debug('ivoa_x509 login did not return a PEM certificate')
            return False
        path = _write_pem(body)
        self.subject.certificate = path
        self._remember_certificate(_origin(challenge_url), path)
        return True

    def _exchange_credentials(self, access_url, standard_id):
        if not access_url or not _is_https(access_url):
            logger.debug('Refusing credentials for non-HTTPS URL %s', access_url)
            return None
        if standard_id not in (STD_BASIC_AA, STD_TLS_WITH_PASSWORD):
            return None
        creds = self._credentials(None, access_url)
        if not creds:
            return None
        session = requests.Session()
        session.trust_env = False
        try:
            if standard_id == STD_TLS_WITH_PASSWORD:
                response = session.post(
                    access_url,
                    data={'username': creds[0], 'password': creds[1]},
                    verify=self.verify,
                    timeout=120)
            else:
                response = session.get(
                    access_url,
                    auth=(creds[0], creds[1]),
                    verify=self.verify,
                    timeout=120)
            # Read the body before the session closes the connection.
            getattr(response, 'content', None)
            return response
        finally:
            session.close()

    def _credentials(self, realm, url):
        host = urlparse(url).hostname
        if self.subject.username:
            return self.subject.get_auth(realm or host)
        if self.subject.netrc in (False, None):
            return None
        for key in _netrc_keys(host, realm):
            creds = self.subject.get_auth(key)
            if creds:
                return creds
        return None

    def _remember_certificate(self, origin, path):
        self._permits = [item for item in self._permits
                         if not (item.kind == 'cert' and item.origin == origin)]
        self._permits.append(_CertPermit(origin, path))
        if self.session is not None:
            self.session.cert = (path, path)

    def _replace(self, kind, permit):
        self._permits = [item for item in self._permits if item.kind != kind]
        self._permits.append(permit)

    def _cached_login_token(self):
        token = getattr(self.subject, '_login_token', None)
        expiry = getattr(self.subject, '_login_token_expiry', None)
        if not token or _login_token_expired(expiry):
            if token:
                self._clear_login_token()
            return None
        return token

    def _store_login_token(self, token):
        self.subject._login_token = token
        self.subject._login_token_expiry = _login_token_expiry(token)
        self._replace('bearer', _BearerPermit(
            _bearer_header(token), TRUSTED_BEARER_DOMAINS))

    def _clear_login_token(self):
        self.subject._login_token = None
        self.subject._login_token_expiry = None
        self._permits = [item for item in self._permits
                         if not (item.kind == 'bearer' and
                                 item.domains is not None)]

    def _restore_login_token(self):
        if self.subject.token:
            return
        token = self._cached_login_token()
        if not token:
            return
        header = _bearer_header(token)
        for item in self._permits:
            if item.kind == 'bearer' and item.header == header:
                return
        self._replace('bearer', _BearerPermit(header, TRUSTED_BEARER_DOMAINS))

    def _reuse_login_token(self, request):
        token = self._cached_login_token()
        if not token or self._request_sent_token(request, token):
            if token and self._request_sent_token(request, token):
                self._clear_login_token()
            return False
        self._restore_login_token()
        return True

    @staticmethod
    def _request_sent_token(request, token):
        if request is None:
            return False
        headers = getattr(request, 'headers', None) or {}
        sent = headers.get('Authorization')
        return sent == _bearer_header(token)

    def _matching_permit(self, url):
        basics = [item for item in self._permits
                  if item.kind == 'basic' and item.matches(url)]
        if basics:
            return max(basics, key=lambda item: len(item.directory))
        for kind in ('cert', 'bearer'):
            for item in self._permits:
                if item.kind == kind and item.matches(url):
                    return item
        return None

    def _apply_permit(self, request, permit):
        self._clear_authorization(request)
        self._clear_cookie(request)
        if permit.kind == 'basic':
            request.headers['Authorization'] = permit.header
            return None
        if permit.kind == 'bearer':
            request.headers['Authorization'] = permit.header
            return None
        if permit.kind == 'cert':
            return permit.path
        return None

    @staticmethod
    def _clear_authorization(request):
        if 'Authorization' in request.headers:
            del request.headers['Authorization']

    @staticmethod
    def _clear_cookie(request):
        if 'Cookie' in request.headers:
            del request.headers['Cookie']


def _login_token_expired(expiry):
    if expiry is None:
        return False
    return time.time() >= expiry


def _login_token_expiry(token):
    """
    Return the token expiry as a Unix timestamp, or None when it cannot be read.
    CADC signed tokens carry expirytime in milliseconds. JWT tokens carry exp.
    """
    if not token:
        return None
    expiry = _cadc_token_expiry(token)
    if expiry is not None:
        return expiry
    return _jwt_token_expiry(token)


def _cadc_token_expiry(token):
    decoded = _decode_b64(token)
    if not decoded or 'expirytime=' not in decoded:
        if token.startswith('expirytime='):
            decoded = token
        else:
            return None
    for field in decoded.split('&'):
        if field.lower().startswith('expirytime='):
            try:
                return int(field.split('=', 1)[1]) / 1000.0
            except (TypeError, ValueError):
                return None
    return None


def _jwt_token_expiry(token):
    parts = token.split('.')
    if len(parts) != 3:
        return None
    payload = _decode_b64(parts[1], urlsafe=True)
    if not payload:
        return None
    try:
        data = json.loads(payload)
        expiry = data.get('exp')
        if expiry is None:
            return None
        return float(expiry)
    except (TypeError, ValueError, AttributeError):
        return None


def _decode_b64(value, urlsafe=False):
    try:
        padded = value + ('=' * (-len(value) % 4))
        decoder = base64.urlsafe_b64decode if urlsafe else base64.b64decode
        return decoder(padded.encode('ascii')).decode('utf-8')
    except Exception:
        return None


def _response_bearer_token(response):
    headers = getattr(response, 'headers', None)
    if headers is None:
        return None
    try:
        token = headers.get(_VO_BEARER_HEADER)
    except Exception:
        return None
    if not token:
        return None
    return token.strip() or None


def _write_pem(body):
    descriptor, path = tempfile.mkstemp(prefix='authvo-', suffix='.pem')
    try:
        os.write(descriptor, body.encode('utf-8'))
    finally:
        os.close(descriptor)
    os.chmod(path, 0o600)
    return path


def rewind_body(request):
    """
    Move a seekable request body back to the start so an authenticated retry
    can send it again. Bytes and text need no rewind. Unseekable bodies fail
    closed so a consumed stream is not repeated.
    """
    body = getattr(request, 'body', None)
    if body is None or isinstance(body, (bytes, str)):
        return True
    seek = getattr(body, 'seek', None)
    if not callable(seek):
        return False
    try:
        seek(0)
    except Exception:
        return False
    return True
