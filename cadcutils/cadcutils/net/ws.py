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
Contains functionality related to interacting with Web Services. Users
of this class can instantiate the BaseWsClient in order to access
the webservices via one of the get, put, post, delete and head
functions that the service supports.

"""

import logging
import sys
import time
import platform
import os
import hashlib

import requests
from requests import Session
from urllib.parse import urlparse
import distro

from cadcutils import exceptions, util, net
from cadcutils import version as cadctools_version
from . import authvo, wscapabilities, ssl_errors, cert_validation

__all__ = ['BaseWsClient', 'BaseDataClient', 'get_resources', 'list_resources',
           'DEFAULT_REGISTRY']

BUFSIZE = 8388608  # Size of read/write buffer
MAX_RETRY_DELAY = 128  # maximum delay between retries
# start delay between retries when Try_After not sent by server.
DEFAULT_RETRY_DELAY = 30
MAX_NUM_RETRIES = 6

SERVICE_RETRY = 'Retry-After'
SERVICE_AVAILABILITY_ID = 'ivo://ivoa.net/std/VOSI#availability'

# Files up to this size might have their md5 checksum pre-computed before
# transferring. For larger files, the added overhead does not justify it.
# Can be overriden
MAX_MD5_COMPUTE_SIZE = 5 * 1024 * 1024
# can be overriden by environment
if os.getenv('CADC_MAX_MD5_COMPUTE_SIZE', None):
    MAX_MD5_COMPUTE_SIZE = int(os.getenv('CADC_MAX_MD5_COMPUTE_SIZE'))

# Files smaller that this size can be send with one request. Larger ones
# required to be split into segments that are sent and acknowledged
# individually
GIB = 1024 * 1024 * 1024
FILE_SEGMENT_THRESHOLD = 5 * GIB  # large files require segments
PREFERRED_SEGMENT_SIZE = 2 * GIB

MD5_MISMATCH_RETRY = 3  # number of times to retry on md5 mismatch errors

# HTTP attribute names
HTTP_LENGTH = 'Content-Length'

# PUT transactions headers/values
PUT_TXN_OP = 'x-put-txn-op'
PUT_TXN_ID = 'x-put-txn-id'
PUT_TXN_TOTAL_LENGTH = 'x-total-length'
PUT_TXN_MIN_SEGMENT = 'x-put-segment-minbytes'
PUT_TXN_MAX_SEGMENT = 'x-put-segment-maxbytes'
# transaction operations
PUT_TXN_START = 'start'
PUT_TXN_COMMIT = 'commit'
PUT_TXN_ABORT = 'abort'
PUT_TXN_REVERT = 'revert'

HEADERS = 'headers'  # name of the kwargs headers arg

# size of the read blocks in data transfers
READ_BLOCK_SIZE = 8 * 1024

# try to disable the unverified HTTPS call warnings
try:
    requests.packages.urllib3.disable_warnings()
except Exception:
    pass


def get_resources(with_caps=True):
    """
    Fetches the registry information regarding the available resources
    and their capabilities
    :param with_caps: True for including capabilities information,
    false otherwise
    :return: List of the form (resource_id, capability url,
    wscapabilities.Capabilities)}
    """
    resources = []
    cr = wscapabilities.CapabilitiesReader()
    response = requests.get(DEFAULT_REGISTRY)
    response.raise_for_status()
    for line in response.text.split('\n'):
        caps = None
        if (not line.startswith('#')) and (len(line.strip()) > 0):
            resource_id, url = line.split('=')
            if with_caps:
                caps_resp = requests.get(url.strip())
                caps_resp.raise_for_status()
                caps = cr.parsexml(caps_resp.text)
            resources.append((resource_id.strip(), url.strip(), caps))
    return resources


def list_resources():
    """
    Displays information about the services and their capabilities.
    """
    resources = get_resources()
    for r in resources:
        if r[2] is None:
            caps_str = 'NA'
        else:
            caps_str = ', '.join(sorted(r[2]._caps.keys()))
        print('{} ({}) - Capabilities: {}\n'.format(r[0], r[1], caps_str))


class BaseWsClient(object):
    """
    Web Service client primarily for CADC services. It is a wrapper class
       around the requests module to facilitate the interaction with the
       server via the get, put, post, delete and head functions (when the
       service supports it).

    Additional functionality that this class transparently offer:
            - discovery the capabilities of the service and their access
            methods
            - handling of transient errors with retrials
            - use of the appropriate credentials when interacting with the
            service
            - proper agent identification for logging on the server

    Three arguments are required in order to instantiate this class:
        1. A valid resource ID corresponding to the Web service that is
        being accessed. cadcutils.net.get_resources lists all the available
        resources at BOOTSTRAP_LOCATION location
        2. A cadcutils.net.Subject instance that contains the user credentials
        (no arguments for anonymous subject, certificate file or basic
        authentication).
        3. Agent is the name and version of the application as it will be
        presented in the HTTP
          request e.g. foo/1.0.2
    Once the BaseWsClient has been instantiated, the get/put/post/delete/head
    functions can be called on it.

    TODO: this implementation is very tightly coupled with the requests
    package, especially the arguments of get/post/put/delete/head that are
    blindly passed and the response object that is returned and the clients
    work with.
       """

    def __init__(self, resource_id, subject, agent, retry=True, host=None,
                 session_headers=None, insecure=False, idempotent_posts=False,
                 server_versions=None):
        """
        Client constructor
        :param resource_id -- ID of the resource being accessed (URI format)
        as it appears in the registry.
        :param subject -- The subject that is using the service
        :type subject: cadcutil.auth.Subject
        :param agent -- Name of the agent (application) that accesses the
        service and its version, e.g. foo/1.0.2
        :type agent: Subject
        :param retry -- True if the client retries on transient errors False
        otherwise
        :param host -- override the name of the host the service is running on
        (for testing purposes)
        :param session_headers -- Headers used throughout the session -
        dictionary format expected.
        :param insecure -- Allow insecure connections over SSL
        :param idempotent_post -- True if all HTTP POSTs can be considered
        idempotent, either because the server can deal with duplicate POSTs or
        because there's a higher level mechanism to deal with this. Idempotent
        POSTs can be automatically re-tried making them more fault tolerant.
        :param server_versions -- Dictionary of server names and corresponding
        supported versions (e.g. {'storage-inventory/raven': '1.0'}) that the
        client uses. This versions are checked for compatibility between cliet
        and server using the `server` HTTP header. If the version is behind
        the server version, a RuntimeException is raised prompting user to
        upgrade the software.
        """

        self.logger = logging.getLogger('BaseWsClient')
        logging.getLogger('BaseWsClient').addHandler(logging.NullHandler())

        if resource_id is None:
            raise ValueError('No resource ID provided')
        if agent is None or not agent:
            raise ValueError('agent is None or empty string')

        self._session = None
        self._auth_probed = False
        self.subject = subject
        self.resource_id = resource_id
        self.retry = retry
        self.session_headers = session_headers
        self.verify = not insecure
        self.idempotent_posts = idempotent_posts
        self._server_versions = server_versions

        # agent is / delimited key value pairs, separated by a space,
        # containing the application name and version,
        # plus the name and version of application libraries.
        # eg: foo/1.0.2 foo-lib/1.2.3
        self.agent = agent

        # Get the package name and version, plus any imported libraries.
        self.package_info = "cadcutils/{} requests/{}".format(
            cadctools_version.version,
            requests.__version__)
        self.python_info = "{}/{}".format(platform.python_implementation(),
                                          platform.python_version())
        self.system_info = "{}/{}".format(platform.system(),
                                          platform.version())
        o_s = sys.platform
        if o_s.lower().startswith('linux'):
            distname = distro.name()
            version = distro.version()
            self.os_info = "{} {}".format(distname, version)
        elif o_s == "darwin":
            release, version, machine = platform.mac_ver()
            self.os_info = "Mac OS X {}".format(release)
        elif o_s.lower().startswith("win32"):
            release, version, csd, ptype = platform.win32_ver()
            self.os_info = "{} {}".format(release, version)

        # build the corresponding capabilities instance
        self.caps = WsCapabilities(self, host)
        self._host = host
        if resource_id.startswith('http'):
            self._host = resource_id
        if self._host is None:
            # Availability may itself require authentication. Host is only a
            # hint; the capabilities probe runs on the first service call.
            try:
                base_url = self.caps.get_access_url(SERVICE_AVAILABILITY_ID)
                self._host = urlparse(base_url).hostname
            except Exception:
                self.logger.debug(
                    'Service host will be resolved after authentication',
                    exc_info=True)

        # Clients should add entries to this dict for specialized
        # conversion of HTTP error codes into particular exceptions.
        #
        # Use this form to include a search string in the response to
        # handle multiple possibilities for a single HTTP code.
        #     XXX : {'SEARCHSTRING1' : exceptionInstance1,
        #            'SEARCHSTRING2' : exceptionInstance2}
        #
        # Otherwise provide a simple HTTP code -> exception mapping
        #     XXX : exceptionInstance
        #
        # The actual conversion is performed by get_exception()
        self._HTTP_STATUS_CODE_EXCEPTIONS = {
            401: exceptions.UnauthorizedException()}

    @property
    def host(self):
        return self._host

    def post(self, resource=None, **kwargs):
        """Wrapper for POST so that we use this client's session
           :param resource represents the resource to access. It can take two
           forms: 1 - a URL or 2 - a tuple representing a Web Service resource
           in which the first member of the tuple is the URI of the resource
           (capability) and the second argument is the path.
           :param kwargs additional arguments to pass to the requests.post
           :returns response as received from the request library
        """
        session = self._get_session()
        session.server_versions = self._server_versions
        return session.post(self._get_url(resource), verify=self.verify, **kwargs)

    def put(self, resource=None, **kwargs):
        """Wrapper for PUT so that we use this client's session
           :param resource represents the resource to access. It can take two
           forms: 1 - a URL or 2 - a tuple representing a Web Service resource
           in which the first member of the tuple is the URI of the resource
           (capability) and
           the second argument is the path.
           :param kwargs additional arguments to pass to the requests.post
           :returns response as received from the request library
        """
        session = self._get_session()
        session.server_versions = self._server_versions
        return session.put(self._get_url(resource), verify=self.verify, **kwargs)

    def get(self, resource, params=None, **kwargs):
        """Wrapper for GET so that we use this client's session
           :param resource represents the resource to access. It can take two
           forms: 1 - a URL or 2 - a tuple representing a Web Service resource
           in which the first member of the tuple is the URI of the resource
           (capability) and the second argument is the path.
           :param params parameters to use with get
           :param kwargs additional arguments to pass to the requests.post
           :returns response as received from the request library
        """
        session = self._get_session()
        session.server_versions = self._server_versions
        return session.get(self._get_url(resource), params=params, verify=self.verify, **kwargs)

    def delete(self, resource=None, **kwargs):
        """Wrapper for DELETE so that we use this client's session
           :param resource represents the resource to access. It can take two
           forms: 1 - a URL or 2 - a tuple representing a Web Service resource
           in which the first member of the tuple is the URI of the resource
           (capability) and the second argument is the path.
           :param kwargs additional arguments to pass to the requests.post
           :returns response as received from the request library
        """
        session = self._get_session()
        session.server_versions = self._server_versions
        return session.delete(self._get_url(resource), verify=self.verify, **kwargs)

    def head(self, resource=None, **kwargs):
        """Wrapper for HEAD so that we use this client's session
           :param resource represents the resource to access. It can take two
           forms: 1 - a URL or 2 - a tuple representing a Web Service resource
           in which the first member of the tuple is the URI of the resource
           (capability) and the second argument is the path.
           :param kwargs additional arguments to pass to the requests.post
           :returns response as received from the request library
        """
        session = self._get_session()
        session.server_versions = self._server_versions
        return session.head(self._get_url(resource), verify=self.verify, **kwargs)

    def is_available(self):
        """
        Checks whether the service is currently available or not
        :return: True if service is available, False otherwise
        """
        try:
            self.get((SERVICE_AVAILABILITY_ID, None))
        except exceptions.HttpException:
            return False
        return True

    def _get_url(self, resource):
        if type(resource) is tuple:
            # this is WS feature / path request
            path = ''
            if (resource[1] is not None) and (len(resource[1]) > 0):
                path = '/{}'.format(resource[1].strip('/'))
            if (len(resource) > 2):
                interface_type = resource[2]
                base_url = self.caps.get_access_url(resource[0],
                                                    interface_type)
            else:
                base_url = self.caps.get_access_url(resource[0])
            access_url = '{}{}'.format(base_url, path)
            return access_url
        else:
            # assume this is url.
            resource_url = urlparse(resource)
            if resource_url.scheme not in ['http', 'https']:
                raise ValueError('Incorrect resource URL: {}'.format(resource))
            return resource

    def _get_session(self):
        # Permits are chosen per request from WWW-Authenticate challenges.
        # A caller-supplied certificate is attached here so the capabilities
        # probe can present it. Username and password wait for a challenge.
        if self._session is None:
            self.logger.debug('Creating session.')
            self._session = RetrySession(
                self.retry, idempotent_posts=self.idempotent_posts)
            # prevent requests from using .netrc
            self._session.trust_env = False
            self._session.auth_handler = authvo.AuthHandler(
                self.subject, verify=self.verify)
            self._session.auth_handler.attach(self._session)
            # A certificate the caller already holds is available before the
            # capabilities probe. Username and password are sent only after a
            # challenge asks for them. A bearer token is applied per request.
            if self.subject.certificate is not None and not self.subject.token:
                if self.subject.validate_certificate:
                    cert_validation.validate_client_certificate(
                        self.subject.certificate)
                self._session.cert = (
                    self.subject.certificate, self.subject.certificate)

        user_agent = "{} {} {} {} ({})".format(self.agent, self.package_info,
                                               self.python_info,
                                               self.system_info, self.os_info)
        self._session.headers.update({"User-Agent": user_agent})
        if self.session_headers is not None:
            for header in self.session_headers:
                self._session.headers.update(self.session_headers)
        self._session.verify = self.verify
        self._session.auth_handler.verify = self.verify
        self._probe_authentication()
        return self._session

    def _probe_authentication(self):
        """
        One preemptive HEAD of the VOSI capabilities URL. Mandatory failure
        (401/403 that this subject cannot satisfy) aborts the service call.
        A 405 falls back to GET. Other probe failures leave later calls reactive.
        """
        if self._auth_probed:
            return
        self._auth_probed = True
        handler = getattr(self._session, 'auth_handler', None)
        if handler is None or not handler.should_probe():
            return
        url = self._capability_probe_url()
        if not url:
            return
        try:
            response = self._session.head(url, verify=self.verify)
        except exceptions.UnexpectedException as ex:
            response = getattr(getattr(ex, 'orig_exception', None),
                               'response', None)
            if getattr(response, 'status_code', None) != 405:
                self.logger.debug('AuthVO capabilities probe failed: %s', ex)
                return
            try:
                response = self._session.get(url, verify=self.verify)
            except (exceptions.UnauthorizedException,
                    exceptions.ForbiddenException):
                raise
            except Exception as get_ex:
                self.logger.debug(
                    'AuthVO capabilities GET probe failed: %s', get_ex)
                return
        except (exceptions.UnauthorizedException,
                exceptions.ForbiddenException):
            raise
        except Exception as ex:
            self.logger.debug('AuthVO capabilities probe failed: %s', ex)
            return
        handler.consider_optional(response)

    def _capability_probe_url(self):
        caps = self.caps
        getter = getattr(caps, '_get_capability_url', None)
        if not callable(getter):
            return None
        try:
            url = getter()
        except Exception as ex:
            self.logger.debug('AuthVO capabilities probe skipped: %s', ex)
            return None
        if not isinstance(url, str):
            return None
        parts = urlparse(url)
        if parts.scheme not in ('http', 'https') or not parts.netloc:
            return None
        return url


class BaseDataClient(BaseWsClient):
    """
    Base class for clients that interact with the CADC storage system (cadcdata
    and vos). Provides utilities for uploading and downloading files
    """

    def upload_file(self, url, src, md5_checksum=None, **kwargs):
        """Method to upload a file to CADC storage (archive or vospace). This
           method takes advantage of features in CADC services that uses
           PUTs with transactions in order to optimize and make the transfer
           more robust. A detailed description of the mechanism can be found
           at https://github.com/opencadc/storage-inventory/blob/master/minoc/PutTransaction.md
           :param url: URL to upload the file to
           :param src: name of the file to upload
           :param md5_checksum: optional md5 checksum of the file content. If
           available, the caller should set the attribute, otherwise the method
           might compute it (for small files) and introduce overhead.
           :param kwargs: other http attributes
           :returns (name_of_uploaded_file, md5_checksum, file_size)
           :throws: HttpExceptions
        """
        stat_info = os.stat(src)
        if stat_info.st_size == 0:
            raise ValueError('Cannot upload empty files')
        if HEADERS not in kwargs:
            kwargs[HEADERS] = {}
        orig_headers = kwargs.get(HEADERS)
        orig_headers[HTTP_LENGTH] = str(stat_info.st_size)

        def combine_headers(new_headers):
            # return a new dictionary that combines the original headers
            # and the new headers
            result = dict(orig_headers)
            result.update(new_headers)
            return result

        src_md5 = md5_checksum
        if not src_md5 and stat_info.st_size <= MAX_MD5_COMPUTE_SIZE:
            src_md5 = BaseDataClient.compute_file_md5(src)

        dest_name = os.path.basename(urlparse(url).path)

        if src_md5:
            # try a HEAD first on the destination
            try:
                response = self._get_session().head(url)
                response.raise_for_status()
                dest_md5 = net.extract_md5(response.headers)
                if dest_md5 and (dest_md5 == src_md5):
                    self.logger.info(
                        'Source and destination identical for {}. Skip transfer!'.format(src))
                    return dest_name, dest_md5, stat_info.st_size
            except Exception:
                # continue
                pass
            if stat_info.st_size < FILE_SEGMENT_THRESHOLD:
                net.add_md5_header(headers=orig_headers, md5_checksum=src_md5)
                # no transactions needed. Also because the md5 of the source is sent
                # with the request, the server is able to check the integrity of the file
                retries = MD5_MISMATCH_RETRY
                start = time.time()
                while retries:
                    try:
                        with open(src, 'rb') as reader:
                            response = self._get_session().put(
                                url,
                                data=reader,
                                verify=self.verify, **kwargs)
                        self.logger.debug('{} uploaded (HTTP {})'.format(
                            src, response.status_code))
                        dest_md5 = net.extract_md5(response.headers)
                        self._log_upload(src, start, stat_info.st_size)
                        return dest_name, dest_md5, stat_info.st_size
                    except exceptions.PreconditionFailedException as e:
                        # retry as this is likely caused by md5 mismatch
                        if not retries:
                            raise e
                        retries -= 1

        if stat_info.st_size < FILE_SEGMENT_THRESHOLD:
            # one go upload with transaction
            retries = MD5_MISMATCH_RETRY
            start = time.time()
            while retries:
                with util.Md5File(src, 'rb') as reader:
                    kwargs[HEADERS] = combine_headers(
                        {PUT_TXN_OP: PUT_TXN_START})
                    response = self._get_session().put(
                        url,
                        data=reader,
                        verify=self.verify, **kwargs)
                trans_id = response.headers.get(PUT_TXN_ID, None)
                # check the file made it OK
                dest_md5 = net.extract_md5(response.headers)
                if dest_md5 != reader.md5_checksum:
                    msg = 'File {} not properly uploaded. ' \
                          'Mismatched md5 src vs dest: {} vs {}'.format(
                            src, reader.md5_checksum, dest_md5)
                    self.logger.warning(msg)
                    if trans_id:
                        # abort transaction
                        kwargs[HEADERS] = combine_headers(
                            {PUT_TXN_ID: trans_id,
                             PUT_TXN_OP: PUT_TXN_ABORT,
                             HTTP_LENGTH: '0'})
                        self._get_session().post(url, verify=self.verify, **kwargs)
                    else:
                        # unfortunately, no way to remove the corrupted file on server
                        pass
                    retries -= 1
                    if retries:
                        self.logger.warning('Retrying')
                        continue
                    else:
                        raise exceptions.TransferException(msg)
                if trans_id:
                    # commit tran
                    kwargs[HEADERS] = combine_headers({
                        PUT_TXN_ID: trans_id,
                        PUT_TXN_OP: PUT_TXN_COMMIT,
                        HTTP_LENGTH: '0'})
                    self._get_session().put(url, verify=self.verify, **kwargs)
                self._log_upload(src, start, stat_info.st_size)
                return dest_name, dest_md5, stat_info.st_size

        # large file that requires multiple segments
        kwargs[HEADERS] = combine_headers({
            HTTP_LENGTH: '0',
            PUT_TXN_TOTAL_LENGTH: str(stat_info.st_size),
            PUT_TXN_OP: PUT_TXN_START})
        response = self._get_session().put(url,
                                           verify=self.verify,
                                           **kwargs)
        trans_id = response.headers.get(PUT_TXN_ID, None)
        if trans_id is None:
            # transactions not supported. Try the upload in one go.
            kwargs[HEADERS] = combine_headers({HTTP_LENGTH: str(stat_info.st_size)})
            retries = MD5_MISMATCH_RETRY
            start = time.time()
            while retries:
                with util.Md5File(src, 'rb') as reader:
                    response = self._get_session().put(
                        url,
                        data=reader,
                        verify=self.verify, **kwargs)
                # check the file made it OK
                dest_md5 = net.extract_md5(response.headers)
                if dest_md5 != reader.md5_checksum:
                    msg = 'File {} not properly uploaded. ' \
                          'Mismatched md5 src vs dest: {} vs {}'.format(
                            src, reader.md5_checksum, dest_md5)
                    # unfortunately, no way to remove the corrupted file on server
                    self.logger.warning(msg)
                    retries -= 1
                    if retries:
                        self.logger.warning('Retrying')
                        continue
                    else:
                        raise exceptions.TransferException(msg)
                self._log_upload(src, start, stat_info.st_size)
                return dest_name, dest_md5, stat_info.st_size
        print('Starting transaction {} on url {}'.format(
            trans_id, url))
        min_segment = response.headers.get(PUT_TXN_MIN_SEGMENT, None)
        max_segment = response.headers.get(PUT_TXN_MAX_SEGMENT, None)
        seg_size = self._get_segment_size(stat_info.st_size,
                                          min_segment,
                                          max_segment)
        current_size = 0
        last_digest = hashlib.md5()
        start = time.time()
        try:
            # Obs -(-stat_info.st_size//seg_size) - ceiling division in PYTHON
            for segment in range(0, -(-stat_info.st_size//seg_size)):
                cur_seg_size = min(seg_size,
                                   stat_info.st_size-segment*seg_size)
                self.logger.debug('Sending segment {} of size {}'.format(
                    segment, cur_seg_size))
                # Note: setting the content length here is irrelevant as
                # requests is going to override it according to the size
                # of the data (as returned by Md5File file handler)
                current_size += cur_seg_size
                retries = MD5_MISMATCH_RETRY
                while retries:
                    try:
                        with util.Md5File(src, 'rb', segment*seg_size,
                                          cur_seg_size) as reader:
                            reader._md5_checksum = last_digest.copy()
                            kwargs[HEADERS] = combine_headers({
                                PUT_TXN_ID: trans_id,
                                HTTP_LENGTH: str(cur_seg_size)})
                            response = self._get_session().put(
                                url,
                                data=reader,
                                verify=self.verify,
                                **kwargs)
                    except exceptions.TransferException as e:
                        self.logger.warning('Errors transfering {} to {}: {}'.
                                            format(src, url, e.msg))
                        try:
                            kwargs[HEADERS] = combine_headers(
                                {PUT_TXN_ID: trans_id,
                                 HTTP_LENGTH: '0'})
                            response = self._get_session().head(
                                url,
                                **kwargs)
                        except Exception as e:
                            self.logger.error(
                                'Could not retrieve transaction {} '
                                'status from {}: {}'.format(trans_id, url,
                                                            str(e)))
                            raise e
                    # check the file made it OK
                    src_md5 = reader.md5_checksum
                    dest_md5 = net.extract_md5(response.headers)
                    if src_md5 != dest_md5:
                        msg = 'File {} not properly uploaded. ' \
                              'Mismatched md5 src vs dest: {} vs {}'.format(
                                src, src_md5, dest_md5)
                        self.logger.warning(msg)
                        retries -= 1
                        if retries:
                            # dest_md5 == None is the start state
                            if dest_md5 and \
                                    (dest_md5 != last_digest.hexdigest()):
                                self.logger.debug('Reverting transaction')
                                kwargs[HEADERS] = combine_headers(
                                    {PUT_TXN_ID: trans_id,
                                     PUT_TXN_OP: PUT_TXN_REVERT,
                                     HTTP_LENGTH: '0'})
                                response = self._get_session().post(
                                    url,
                                    verify=self.verify,
                                    **kwargs)
                                dest_md5 = net.extract_md5(response.headers)
                            if dest_md5 is None or \
                                    dest_md5 == last_digest.hexdigest():
                                self.logger.warning('Retrying')
                                continue
                            else:
                                self.logger.error(
                                    'BUG: reverted transaction does not match '
                                    'last md5: {} != {}'.format(
                                        dest_md5, last_digest.hexdigest()))
                        raise exceptions.TransferException(msg)
                    last_digest = reader._md5_checksum
                    break
        except BaseException as e:
            if trans_id:
                # abort transaction
                self.logger.debug('Aborting transaction {}'.format(trans_id))
                kwargs[HEADERS] = combine_headers({PUT_TXN_ID: trans_id,
                                                   PUT_TXN_OP: PUT_TXN_ABORT,
                                                   HTTP_LENGTH: '0'})
                self._get_session().post(url, verify=self.verify, **kwargs)
                self.logger.warning('Transaction {} aborted'.format(trans_id))
                raise e

        # commit tran
        self.logger.debug('Commit transaction')
        kwargs[HEADERS] = combine_headers({
            PUT_TXN_ID: trans_id,
            PUT_TXN_OP: PUT_TXN_COMMIT,
            HTTP_LENGTH: '0'})
        self._get_session().put(url, verify=self.verify, **kwargs)
        self._log_upload(src, start, stat_info.st_size)
        return dest_name, dest_md5, stat_info.st_size

    def _log_upload(self, src, start, size):
        duration = time.time() - start
        self.logger.info(
            'Successfully uploaded file {} in {}s '
            '(avg. speed: {}MB/s)'.format(
                src, round(duration, 2),
                round(size / 1024 / 1024 / duration, 2)))

    @staticmethod
    def _get_segment_size(file_size, min_segment, max_segment):
        segment_size = min(file_size, PREFERRED_SEGMENT_SIZE)
        if min_segment:
            segment_size = max(segment_size, int(min_segment))
        if max_segment:
            segment_size = min(segment_size, int(max_segment))
        return segment_size

    @staticmethod
    def _resolve_destination_file(dest, src_md5, default_file_name):
        # returns destination absolute file name as well as a temporary
        # destination to be used during the transfer
        if (dest is None) and (default_file_name is None):
            raise ValueError('BUG: Cannot resolve file name')
        if dest is not None:
            # got a dest name?
            if os.path.isdir(dest):
                final_dest = os.path.join(dest, default_file_name)
            else:
                final_dest = dest
        else:
            final_dest = os.path.basename(default_file_name)
        if src_md5:
            dir_name = os.path.dirname(final_dest)
            file_name = os.path.basename(final_dest)
            temp_dest = os.path.join(
                dir_name, '{}-{}.part'.format(file_name, src_md5))
            return final_dest, temp_dest
        else:
            return final_dest, final_dest

    def compute_file_md5(file_path, undigested=False):
        """Compute the md5 hash of a file.
        Args:
            file_path (pathlib.Path): the path to the file.
            undigested (bool): if True, returns the md5 hash object instead of
            the hexdigest. Caller can continue to update the hash before calling
            hexdigest

        Returns:
            str: the md5 hash of the file.
        """
        md5_hash = hashlib.md5()
        buffer_size = 8 * 1024
        with open(file_path, 'rb') as file:
            while file_buffer := file.read(buffer_size):
                md5_hash.update(file_buffer)
        if undigested:
            return md5_hash
        else:
            return md5_hash.hexdigest()

    def download_file(self, url, dest=None, **kwargs):
        """Method to download a file from CADC storage (archive or vospace).
           This method takes advantage of the HTTP Range feature available
           with the CADC services to optimize and make the transfer more
           robust.
           :param url: URL to get the file from
           :param dest: name of the file to store it to. If it's the name of
           the directory to save it to, it will use the Content-Disposition for
           the file name. By default, it saves the file in the current
           directory.
           :param kwargs: other http attributes
           :return: (file_name, md5_checksum, file_size)
           :throws: HttpExceptions

        """
        response = self.get(url, stream=True, **kwargs)
        src_md5 = net.extract_md5(response.headers)
        src_size = int(response.headers.get(HTTP_LENGTH, 0))
        content_disp = net.get_header_filename(response.headers)
        if hasattr(dest, 'read'):
            dest.write(response.raw.read())
            return content_disp, src_md5, src_size
        else:
            final_dest, temp_dest = self._resolve_destination_file(
                dest=dest, src_md5=src_md5, default_file_name=content_disp)
            if os.path.isfile(final_dest) and \
               src_size == os.stat(final_dest).st_size and \
               src_md5 == BaseDataClient.compute_file_md5(final_dest):
                # nothing to be done
                self.logger.info(
                    'Source and destination identical for {}. Skip transfer!'.format(final_dest))
                return os.path.basename(final_dest), src_md5, src_size
            if src_md5 and src_size and os.path.isfile(temp_dest):
                stat_info = os.stat(temp_dest)
                if not stat_info.st_size or stat_info.st_size >= src_size:
                    # Note: the existence of a complete temporary file should
                    # be a bug. It's more likely that it's corrupted hence the
                    # removal below
                    os.remove(temp_dest)
                else:
                    if response.headers.get('Accept-Ranges', None) and \
                       response.headers.get('Accept-Ranges').strip() == \
                            'bytes':
                        # do a range request
                        response.raw.close()  # close existing stream
                        headers = {
                            'Range': 'bytes={}-'.format(stat_info.st_size)}
                        response = self.get(url, stream=True, headers=headers)
                        # at some point the warnings below should become errors
                        # even if the code can deal with a 200 response as well
                        # right now, these can be useful in debugging
                        if response.status_code != \
                                requests.codes.partial_content:
                            self.logger.warning(
                                'Expected partial content for range request')
                        exp_cr = 'bytes {}-{}/{}'.format(stat_info.st_size,
                                                         src_size - 1,
                                                         src_size)
                        actual_cr = response.headers.get('Content-Range', '')
                        if actual_cr != exp_cr:
                            self.logger.warning(
                                'Content-Range expected {} vs '
                                'received {}'.format(exp_cr, actual_cr))
            # need to send the original file content-length. The Range response
            # contains the content-length of the range.
            dest_md5, dest_size = self._save_bytes(response, src_size, temp_dest, None)
            os.rename(temp_dest, final_dest)
            return os.path.basename(final_dest), dest_md5, dest_size

    def _save_bytes(self, response, src_length, dest_file, process_bytes=None):
        # requests automatically decompresses the data.
        # Tell it to do it only if it had to
        hash_md5 = hashlib.md5()
        src_md5 = net.extract_md5(response.headers)

        class RawRange(object):
            """
            Wrapper class to make response.raw.read work as iterator and behave
            the same way as the corresponding response.iter_content. Useful
            with a progress bar.
            """

            def __init__(self, rsp):
                """
                :param rsp: HTTP response object
                """
                self._read = rsp.raw.read
                self.block_size = 0

            def __iter__(self):
                return self

            def __next__(self):
                return self.next()

            def next(self):
                # reads the next raw block
                data = self._read(self.block_size)
                if len(data) > 0:
                    if src_md5:
                        hash_md5.update(data)
                    return data
                else:
                    raise StopIteration()

            def get_instance(self, block_size):
                self.block_size = block_size
                return self

        update_mode = 'wb'
        dest_length = 0
        if os.path.isfile(dest_file) and os.stat(dest_file).st_size > 0:
            if response.status_code == requests.codes.partial_content:
                # Can resume download. Digest existing content on disk first
                update_mode = 'ab'
                hash_md5 = BaseDataClient.compute_file_md5(dest_file, undigested=True)
                dest_length = os.stat(dest_file).st_size
            else:
                os.remove(dest_file)

        rr = RawRange(response)
        reader = rr.get_instance
        # TODO - progress bar
        # if logger.isEnabledFor(logging.INFO) and total_length:
        #     chunks = progress.bar(reader(
        #         READ_BLOCK_SIZE),
        #         expected_size=((total_length / READ_BLOCK_SIZE) + 1))
        # else:
        dest_downloaded = 0
        chunks = reader(READ_BLOCK_SIZE)
        start = time.time()
        with open(dest_file, update_mode) as dest:
            for chunk in chunks:
                if process_bytes is not None:
                    process_bytes(chunk)
                dest.write(chunk)
                dest_downloaded += len(chunk)
        dest_md5 = hash_md5.hexdigest()
        dest_length += dest_downloaded
        if src_length and src_length != dest_length:
            error_msg = 'Sizes of source and downloaded file do not match: ' \
                        '{} vs {}'.format(src_length, dest_length)
        elif (src_md5 is not None) and (src_md5 != dest_md5):
            error_msg = 'Downloaded file is corrupted: expected md5({}) != ' \
                        'actual md5({})'.format(src_md5, dest_md5)
        else:
            duration = time.time() - start
            self.logger.info(
                'Successfully downloaded file {} in {}s '
                '(avg. speed: {}MB/s)'.format(
                    dest_file, round(duration, 2),
                    round(dest_downloaded / 1024 / 1024 / duration, 2)))
            return dest_md5, dest_length
        if not src_length or not src_md5:
            # clean up the temporary file
            os.remove(dest_file)
        raise exceptions.TransferException(error_msg)


def _check_server_version(supported_versions, server_header):
    if not supported_versions or not server_header:
        return
    for server in supported_versions.keys():
        logging.debug("Check server {}".format(server_header))
        if server in server_header:
            s_major, s_minor = [int(x) for x in supported_versions[server].split('.')]
            actual_version = server_header.split(server + '-')
            if len(actual_version) != 2:
                raise ValueError('Cannot parse server version: ' + server_header)
            # just in case more info is added after version
            actual_version = actual_version[1].split(' ')[0]
            if actual_version.count('.') < 1:
                raise ValueError('Expected at least major.minor server version: ' + server_header)
            a_major, a_minor = [int(x) for x in actual_version.split('.')[:2]]
            if a_major < s_major or a_minor <= s_minor:
                return
            logging.debug(
                'Version incompatibility for {} - Client({}.{}) vs Server({}.{})'.format(
                    server, s_major, s_minor, a_major, a_minor))
            raise RuntimeError(
                'Client and server software not compatible anymore. Please upgrade application.')


class RetrySession(Session):
    """ Session that automatically does a number of retries for failed
        transient errors. The time between retries double every time until a
        maximum of 30sec is reached

        This does not work with POST method

        The following network errors are considered transient:
            requests.codes.unavailable,
            requests.codes.service_unavailable,
            requests.codes.gateway_timeout,
            requests.codes.request_timeout,
            requests.codes.timeout,
            requests.codes.precondition_failed,
            requests.codes.precondition,
            requests.codes.payment_required,
            requests.codes.payment

        In addition, the Connection error 'Connection reset by remote user'
        also triggers a retry
        """

    retry_errors = [requests.codes.unavailable,
                    requests.codes.service_unavailable,
                    requests.codes.gateway_timeout,
                    requests.codes.request_timeout,
                    requests.codes.timeout,
                    requests.codes.payment_required,
                    requests.codes.payment]

    def __init__(self, retry=True, start_delay=1, idempotent_posts=False,
                 *args, **kwargs):
        """
        ::param retry: set to False if retries not required
        ::param start_delay: start delay interval between retries (default=1s).
                Note that for HTTP 503, this code follows the retry timeout
                set by the server in Retry-After
        ::param idempotent_posts: POST requests in general are not idempotent
        and they are not automatically re-tried on failures. Setting this flag
        to true can override that, in case when a specific client-server
        implementation can handle duplicate POST requests at a higher level.
        """
        self.logger = logging.getLogger('RetrySession')
        self.retry = retry
        self.start_delay = start_delay
        self.idempotent_posts = idempotent_posts
        super(RetrySession, self).__init__(*args, **kwargs)
        self._server_versions = None  # server versions that client supports

    @property
    def server_versions(self):
        return self._server_versions

    @server_versions.setter
    def server_versions(self, versions):
        self._server_versions = versions

    @property
    def token(self):
        if 'Authorization' in self.headers:
            _ = self.headers['Authorization'].split(' ')
            if len(_) == 2:
                return _[1]
            else:
                return None
        else:
            return None

    @token.setter
    def token(self, token):
        if token:
            if token.strip().lower().startswith('bearer '):
                bearer = ''
            else:
                bearer = 'Bearer '
            self.headers['Authorization'] = bearer + token
        else:
            if 'Authorization' in self.headers:
                del self.headers['Authorization']

    def send(self, request, **kwargs):
        """
        Send a given PreparedRequest, wrapping the connection to service in
        try/except that retries on
        Connection reset by peer.
        :param request: The prepared request to send._session
        :param kwargs: Any keywords the adaptor for the request accepts.
        :return: the response
        :rtype: requests.Response
        """
        # merge kwargs with env
        proxies = kwargs.get('proxies') or {}
        settings = self.merge_environment_settings(
            request.url, proxies, kwargs.get('stream'), kwargs.get('verify'),
            kwargs.get('cert'))
        kwargs.update(settings)
        self._apply_request_auth(request, kwargs)

        # requests does not provide a default timeout, hence we might need
        # to add it
        if 'timeout' not in kwargs or kwargs['timeout'] is None:
            kwargs['timeout'] = 120

        if (request.method.upper() == 'POST') and self.idempotent_posts:
            self.logger.debug(
                'POST requests considered idempotent. re-tries enabled')

        if (request.method.upper() != 'POST' or self.idempotent_posts) \
           and self.retry:
            current_delay = max(self.start_delay, DEFAULT_RETRY_DELAY)
            current_delay = min(current_delay, MAX_RETRY_DELAY)
            num_retries = 0
            self.logger.debug(
                "Sending request {0}  to server.".format(request))
            current_error = None
            while True:
                try:
                    response = super(RetrySession, self).send(request,
                                                              **kwargs)
                    response = self._retry_authentication(
                        request, kwargs, response)
                    self.check_status(response)
                    return response
                except requests.exceptions.ConnectTimeout as ct:
                    # retry on timeouts
                    current_error = ct
                    self.logger.debug(ct)
                except requests.exceptions.ReadTimeout as rt:
                    # this could happen after the request has made it to
                    # the server so it should be re-done
                    raise exceptions.TransferException(
                        'Read timeout on {}'.format(request.url), rt)
                except requests.HTTPError as e:
                    if e.response.status_code not in self.retry_errors:
                        raise exceptions.HttpException(e)
                    current_error = e
                    if e.response.status_code == requests.codes.unavailable:
                        # is there a delay from the server (Retry-After)?
                        try:
                            current_delay = int(
                                e.response.headers.get(SERVICE_RETRY,
                                                       current_delay))
                            current_delay = min(current_delay, MAX_RETRY_DELAY)
                        except Exception:
                            pass
                except requests.ConnectionError as ce:
                    raise ssl_errors.connection_error_to_exception(
                        ce, url=request.url,
                        cert=kwargs.get('cert') or getattr(self, 'cert', None))
                if num_retries == MAX_NUM_RETRIES:
                    break
                self.logger.debug(
                    "Error {}. Resending request in {}s ...".format(
                        str(current_error), current_delay))
                time.sleep(current_delay)
                num_retries += 1
                current_delay = min(current_delay * 2, MAX_RETRY_DELAY)
            raise exceptions.HttpException(current_error)
        else:
            try:
                response = super(RetrySession, self).send(request, **kwargs)
                response = self._retry_authentication(
                    request, kwargs, response)
            except requests.ConnectionError as ce:
                if isinstance(ce, requests.exceptions.ConnectTimeout):
                    raise
                raise ssl_errors.connection_error_to_exception(
                    ce, url=request.url,
                    cert=kwargs.get('cert') or getattr(self, 'cert', None))
            self.check_status(response, retry=False)
            return response

    def _apply_request_auth(self, request, kwargs):
        """Attach an AuthVO permit. No handler leaves the request unchanged."""
        handler = getattr(self, 'auth_handler', None)
        if handler is None:
            return
        cert = handler.prepare(request)
        if cert:
            kwargs['cert'] = (cert, cert)
        else:
            kwargs['cert'] = None

    def _retry_authentication(self, request, kwargs, response):
        """
        On 401 or 403, negotiate one challenge and send the request again.
        A second challenge on the retry is not negotiated.
        """
        handler = getattr(self, 'auth_handler', None)
        if handler is None:
            return response
        if getattr(request, '_authvo_retried', False):
            handler.note_identity(response)
            return response
        status = getattr(response, 'status_code', None)
        if status not in (requests.codes.unauthorized, requests.codes.forbidden):
            handler.note_identity(response)
            return response
        if not handler.negotiate(response, request):
            return response
        if not authvo.rewind_body(request):
            self.logger.debug(
                'AuthVO challenge received but the request body cannot be '
                'rewound; not retrying %s', request.url)
            return response
        request._authvo_retried = True
        self._apply_request_auth(request, kwargs)
        response = super(RetrySession, self).send(request, **kwargs)
        handler.note_identity(response)
        return response

    def check_status(self, response, retry=True):
        """
        Check the response status. Maps the application related requests
        error status into Exceptions and raises the others
        :param response: response
        :param retry: request can be re-tried. Let the re-tried errors through
        :return:
        """
        _check_server_version(self.server_versions, response.headers.get('server', None))
        try:
            response.raise_for_status()
        except requests.HTTPError as e:
            if e.response.status_code == requests.codes.not_found:
                raise exceptions.NotFoundException(orig_exception=e)
            elif e.response.status_code == requests.codes.unauthorized:
                raise exceptions.UnauthorizedException(orig_exception=e)
            elif e.response.status_code == requests.codes.forbidden:
                raise exceptions.ForbiddenException(orig_exception=e)
            elif e.response.status_code == requests.codes.bad_request:
                raise exceptions.BadRequestException(orig_exception=e)
            elif e.response.status_code == requests.codes.precondition_failed:
                raise exceptions.PreconditionFailedException(orig_exception=e)
            elif e.response.status_code == requests.codes.conflict:
                raise exceptions.AlreadyExistsException(orig_exception=e)
            elif e.response.status_code == \
                    requests.codes.internal_server_error:
                raise exceptions.InternalServerException(orig_exception=e)
            elif e.response.status_code == \
                    requests.codes.request_entity_too_large:
                raise exceptions.ByteLimitException(orig_exception=e)
            elif retry and e.response.status_code in self.retry_errors:
                raise e
            else:
                raise exceptions.UnexpectedException(orig_exception=e)


DEFAULT_REGISTRY = \
    'https://cadc-west-01.canfar.net/reg/resource-caps'
REG_REFRESH_INTERVAL = 10 * 60
CACHE_LOCATION = os.path.join(os.path.expanduser("~"), '.config',
                              'cadc-registry')
REGISTRY_FILE = 'resource-caps'


class WsCapabilities(object):
    """
    Contains the capabilities of Web Services. The most useful function is
    get_access_url that returns the url corresponding to a feature of a
    Web Service
    """

    def __init__(self, ws_client, host=None):
        """
        :param ws_client: WebService client that the capabilities are required
        for
        :param host: use this host rather than the default CADC host for
        reg lookup
        """
        self.logger = logging.getLogger('WsCapabilities')
        self.ws = ws_client
        self._host = host
        cache_location = CACHE_LOCATION
        if host is not None:
            cache_location = os.path.join(cache_location, 'alt-domains', host)

        if not os.path.isdir(cache_location):
            os.makedirs(cache_location)

        # check the registry file in cache if it requires a refresh
        self.reg_file = os.path.join(cache_location, REGISTRY_FILE)
        resource_id = urlparse(ws_client.resource_id)
        self.caps_file = os.path.join(cache_location, resource_id.netloc,
                                      resource_id.path.strip('/'))
        # the name of the cached capabilities files is preceeded by a ".". Old
        # files don't have this rule so delete them if they exist. The
        # following block should be eventually removed
        if os.path.isfile(self.caps_file):
            os.remove(self.caps_file)
        # prefix the name of the file with '.' to avoid collisions with
        # subdirectory names
        self.caps_file = '/.'.join(self.caps_file.rsplit('/', 1))
        self.last_regtime = 0
        self.last_capstime = 0
        self._caps_reader = wscapabilities.CapabilitiesReader()
        self.caps_urls = {}
        self.features = {}
        self.capabilities = {}

    def get_access_url(self, feature, interface_type='vs:ParamHTTP'):
        """
        Returns the access URL corresponding to a feature and the
        authentication information associated with the subject that created
        the Web Service client
        :param feature: Web Service feature
        :param interface_type: the type of the interface
        :return: corresponding access URL
        """

        if (time.time() - self.last_capstime) > REG_REFRESH_INTERVAL:
            caps = self._fetch_capabilities_document()
            # caps is a string but it's xml content claims it's utf-8 encode,
            # hence need to encode it before
            # parsing it.
            self.capabilities = self._caps_reader.parsexml(
                caps.encode('utf-8'))
            if (time.time() - self.last_capstime) > REG_REFRESH_INTERVAL:
                self.last_capstime = time.time()

        return self.capabilities.get_access_url(feature, interface_type)

    def _fetch_capabilities_document(self):
        """
        Load the capabilities document. After an AuthVO probe, fetch through
        the client session so the negotiated permit is presented. Before that,
        and for anonymous clients, keep the cached anonymous fetch.
        """
        url = self._get_capability_url()
        session = getattr(self.ws, '_session', None)
        if getattr(self.ws, '_auth_probed', False) is True and session is not None:
            response = session.get(url, verify=self.ws.verify)
            content = response.text
            if content is None or len(content.strip(' ')) == 0:
                raise exceptions.HttpException(
                    'Received empty capabilities document')
            directory = os.path.dirname(self.caps_file)
            if directory and not os.path.isdir(directory):
                os.makedirs(directory)
            with open(self.caps_file, 'w') as cache:
                cache.write(content)
            return content
        return util.get_url_content(url=url,
                                    cache_file=self.caps_file,
                                    refresh_interval=REG_REFRESH_INTERVAL,
                                    verify=self.ws.verify)

    @property
    def host(self):
        return self._host

    def _get_capability_url(self):
        """
        Parses the registry information and returns the url of the
        capabilities feature of the Web Service
        :return: URL to the capabilities feature
        """
        if self.ws.resource_id.startswith('http'):
            return '{}/capabilities'.format(self.ws.resource_id)
        if (time.time() - self.last_regtime) > REG_REFRESH_INTERVAL:
            if self.last_regtime == 0:
                # startup
                try:
                    self.last_regtime = os.path.getmtime(self.reg_file)
                except OSError:
                    # cannot read the cache file for whatever reason
                    pass

            # replace registry host name if necessary
            registry_url = DEFAULT_REGISTRY
            url = urlparse(registry_url)
            if self._host is not None and url.netloc != self._host:
                registry_url = '{}://{}{}'.format(url.scheme, self._host,
                                                  url.path)
            self.logger.debug('Resolved URL: {}'.format(registry_url))

            reg = util.get_url_content(url=registry_url,
                                       cache_file=self.reg_file,
                                       refresh_interval=REG_REFRESH_INTERVAL,
                                       verify=self.ws.verify)
            self.caps_urls = {}
            if (time.time() - self.last_regtime) > REG_REFRESH_INTERVAL:
                self.last_regtime = time.time()
            # parse it
            for line in reg.split('\n'):
                if not line.startswith('#') and (len(line) > 0):
                    feature, url = line.split('=')
                    self.caps_urls[feature.strip()] = url.strip()
        if self.ws.resource_id not in self.caps_urls:
            raise AttributeError(
                'Resource ID {} not found. Available resource IDs: {}'.
                format(self.ws.resource_id, self.caps_urls.keys()))
        return self.caps_urls[self.ws.resource_id]
