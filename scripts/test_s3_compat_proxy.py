"""Unit tests for scripts/s3_compat_proxy.py multipart and ETag/conditional rules."""
import base64
import hashlib
import http.server
import threading
import unittest
import urllib.error
import urllib.parse
import urllib.request

from s3_compat_proxy import S3CompatibilityProxy

HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class _MockUpstream:
    def __init__(self):
        self.objects = {}
        self.uploads = {}
        self.next_id = 0
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def _read_body(self):
                length = int(self.headers.get('Content-Length', '0'))
                return self.rfile.read(length) if length else b''

            def _send(self, status, body=b'', headers=None):
                self.send_response(status)
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                if self.command != 'HEAD':
                    self.wfile.write(body)

            def do_POST(self):
                body = self._read_body()
                q = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query, keep_blank_values=True)
                path = urllib.parse.urlsplit(self.path).path
                if 'uploads' in q:
                    owner.next_id += 1
                    uid = f'u-{owner.next_id}'
                    owner.uploads[uid] = {'path': path, 'parts': {}}
                    xml = f'<InitiateMultipartUploadResult><UploadId>{uid}</UploadId></InitiateMultipartUploadResult>'.encode()
                    self._send(200, xml, {'Content-Type': 'application/xml', 'ETag': '"should-be-stripped"'})
                    return
                if 'uploadId' in q:
                    uid = q['uploadId'][0]
                    up = owner.uploads.pop(uid)
                    assembled = b''.join(up['parts'][n] for n in sorted(up['parts']))
                    owner.objects[path] = assembled
                    xml = (
                        f'<CompleteMultipartUploadResult><Bucket>b</Bucket><Key>{path}</Key>'
                        f'<ETag>"composite-etag-2"</ETag></CompleteMultipartUploadResult>'
                    ).encode()
                    self._send(200, xml, {'Content-Type': 'application/xml', 'ETag': '"composite-etag-2"'})
                    return
                self._send(405)

            def do_PUT(self):
                body = self._read_body()
                q = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query, keep_blank_values=True)
                path = urllib.parse.urlsplit(self.path).path
                if any(q.get('uploadId', [])) and any(q.get('partNumber', [])):
                    uid = q['uploadId'][0]
                    part_num = int(q['partNumber'][0])
                    owner.uploads[uid]['parts'][part_num] = body
                    self._send(200, b'', {'ETag': f'"part-token-{part_num}"'})
                    return
                owner.objects[path] = body
                self._send(200, b'', {'ETag': '"single-put-etag"'})

            def do_GET(self):
                path = urllib.parse.urlsplit(self.path).path
                if path not in owner.objects:
                    self._send(404, b'<Error><Code>NoSuchKey</Code></Error>')
                    return
                self._send(200, owner.objects[path], {'ETag': '"get-etag"'})

            def do_DELETE(self):
                q = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query, keep_blank_values=True)
                path = urllib.parse.urlsplit(self.path).path
                if 'uploadId' in q:
                    owner.uploads.pop(q['uploadId'][0], None)
                    self._send(204)
                    return
                owner.objects.pop(path, None)
                self._send(204)

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f'http://127.0.0.1:{self.server.server_port}'

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


def _md5_b64(data):
    return base64.b64encode(hashlib.md5(data).digest()).decode()


def _request(url, method='GET', data=None, headers=None):
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    try:
        with HTTP.open(req, timeout=5) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as exc:
        with exc:
            return exc.code, dict(exc.headers), exc.read()


class S3CompatProxyMultipartTest(unittest.TestCase):
    def setUp(self):
        self.upstream = _MockUpstream()
        self.proxy = S3CompatibilityProxy(self.upstream.url)

    def tearDown(self):
        self.proxy.close()
        self.upstream.close()

    def test_multipart_allowed_and_object_etags_stripped(self):
        base = self.proxy.url + '/bucket/key.pack'
        status, headers, body = _request(base + '?uploads', method='POST', data=b'')
        self.assertEqual(status, 200)
        self.assertNotIn('ETag', headers)
        self.assertIn(b'<UploadId>u-1</UploadId>', body)

        p1, p2 = b'hello-', b'multipart'
        status, headers, _ = _request(base + '?partNumber=1&uploadId=u-1', method='PUT',
                                      data=p1, headers={'Content-MD5': _md5_b64(p1)})
        self.assertEqual(status, 200)
        self.assertEqual(headers.get('ETag'), '"part-token-1"')

        status, headers, _ = _request(base + '?partNumber=2&uploadId=u-1', method='PUT',
                                      data=p2, headers={'Content-MD5': _md5_b64(p2)})
        self.assertEqual(status, 200)
        self.assertEqual(headers.get('ETag'), '"part-token-2"')

        complete_xml = (
            b'<CompleteMultipartUpload>'
            b'<Part><PartNumber>1</PartNumber><ETag>"part-token-1"</ETag></Part>'
            b'<Part><PartNumber>2</PartNumber><ETag>"part-token-2"</ETag></Part>'
            b'</CompleteMultipartUpload>'
        )
        status, headers, body = _request(base + '?uploadId=u-1', method='POST', data=complete_xml)
        self.assertEqual(status, 200)
        self.assertNotIn('ETag', headers)
        self.assertNotIn(b'<ETag>', body)

        status, headers, body = _request(base, method='GET')
        self.assertEqual(status, 200)
        self.assertEqual(body, p1 + p2)
        self.assertNotIn('ETag', headers)

        # Single PUT still strips ETag.
        single = b'small'
        status, headers, _ = _request(self.proxy.url + '/bucket/small.pack', method='PUT',
                                      data=single, headers={'Content-MD5': _md5_b64(single)})
        self.assertEqual(status, 200)
        self.assertNotIn('ETag', headers)

        # Abort multipart upload works and is counted.
        status, _, _ = _request(base + '?uploads', method='POST', data=b'')
        self.assertEqual(status, 200)
        status, _, _ = _request(base + '?uploadId=u-2', method='DELETE')
        self.assertEqual(status, 204)

        snap = self.proxy.snapshot()
        self.assertEqual(snap['multipart_create_requests'], 2)
        self.assertEqual(snap['multipart_part_requests'], 2)
        self.assertEqual(snap['multipart_complete_requests'], 1)
        self.assertEqual(snap['multipart_abort_requests'], 1)
        self.assertEqual(snap['put_requests'], 3)
        self.assertEqual(snap['put_content_md5'], 3)
        self.assertEqual(snap['bad_content_md5'], 0)
        self.assertEqual(snap['conditional_requests_rejected'], 0)
        self.assertGreaterEqual(snap['etag_headers_removed'], 4)

    def test_conditional_headers_bad_md5_and_list_multipart_rejected(self):
        base = self.proxy.url + '/bucket/key.pack'
        # Conditional headers on multipart operations are still rejected with 501.
        for method, suffix in [
            ('POST', '?uploads'),
            ('PUT', '?partNumber=1&uploadId=u-1'),
            ('POST', '?uploadId=u-1'),
            ('DELETE', '?uploadId=u-1'),
        ]:
            status, _, _ = _request(base + suffix, method=method, data=b'x' if method in ('PUT', 'POST') else None,
                                    headers={'If-None-Match': '*'})
            self.assertEqual(status, 501)

        # Additional S3 conditional headers are also rejected with 501.
        for hdr in ('x-amz-if-match-size', 'x-amz-mp-object-size'):
            status, _, _ = _request(base + '?uploadId=u-1', method='POST', data=b'<CompleteMultipartUpload/>',
                                    headers={hdr: '123'})
            self.assertEqual(status, 501)

        # Missing or empty Content-MD5 on UploadPart / PUT is rejected with 400.
        status, _, body = _request(base + '?partNumber=1&uploadId=u-1', method='PUT', data=b'payload')
        self.assertEqual(status, 400)
        self.assertIn(b'MissingContentMD5', body)

        status, _, body = _request(base, method='PUT', data=b'payload', headers={'Content-MD5': ''})
        self.assertEqual(status, 400)
        self.assertIn(b'BadDigest', body)

        # Bad Content-MD5 on UploadPart is rejected with 400 BadDigest.
        status, _, body = _request(base + '?partNumber=1&uploadId=u-1', method='PUT',
                                   data=b'payload', headers={'Content-MD5': _md5_b64(b'wrong')})
        self.assertEqual(status, 400)
        self.assertIn(b'BadDigest', body)

        # Blank uploadId/partNumber query params must not bypass ETag stripping.
        status, headers, _ = _request(base + '?uploadId=&partNumber=', method='PUT',
                                      data=b'single', headers={'Content-MD5': _md5_b64(b'single')})
        self.assertEqual(status, 200)
        self.assertNotIn('ETag', headers)

        # ListMultipartUploads and ListParts are rejected with 501.
        for suffix in ('?uploads', '?uploadId=u-1'):
            status, _, _ = _request(base + suffix, method='GET')
            self.assertEqual(status, 501)

        snap = self.proxy.snapshot()
        self.assertEqual(snap['conditional_requests_rejected'], 6)
        self.assertEqual(snap['bad_content_md5'], 3)
        self.assertEqual(snap['list_multipart_rejected'], 2)

    def test_xml_etag_variants_stripped(self):
        from s3_compat_proxy import XML_ETAG_RE
        for sample in (
            b'<ETag>"abc-2"</ETag>',
            b'<s3:ETag xmlns:s3="http://s3.amazonaws.com/doc/2006-03-01/">"abc-2"</s3:ETag>',
            b'<ETag ><![CDATA["abc-2"]]></ETag >',
        ):
            self.assertEqual(XML_ETAG_RE.sub(b'', sample), b'')


if __name__ == '__main__':
    unittest.main()
