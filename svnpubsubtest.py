import json
import unittest
from unittest.mock import Mock
from svnpubsub.bgworker import BackgroundJob, BackgroundWorker
from svnpubsub.client import commits_url
from svnpubsub.server import Commit, SvnPubSub


def commit(**kwargs):
    return dict({'type': 'svn', 'format': 1, 'repository': 'uuid', 'id': 42, 'changed': {}}, **kwargs)


class PurposeTestCase(unittest.TestCase):

    def setUp(self):
        self.pubsub = SvnPubSub(Commit)
        self.pubsub.clients = []

    def subscribe(self, uri, purposes=None, accept=None):
        request = Mock(uri=uri, args={b'purpose': purposes} if purposes else {})
        request.getHeader.return_value = accept
        request.client.port = 1234
        request.getClientIP.return_value = '127.0.0.1'
        self.pubsub.render_GET(request)
        self.addCleanup(setattr, self.pubsub.clients[-1], 'alive', False)
        request.write.reset_mock()
        return request

    def publish(self, body):
        request = Mock()
        request.getClientIP.return_value = '127.0.0.1'
        request.content.read.return_value = json.dumps(body)
        return request, self.pubsub.render_PUT(request)

    def test_commit_with_purpose_only_reaches_matching_subscribers(self):
        plain = self.subscribe(b'/commits')
        build = self.subscribe(b'/commits?purpose=build', [b'build'])
        matching = [
            self.subscribe(b'/commits?purpose=indexing', [b'indexing']),
            self.subscribe(b'/commits/svn/uuid?purpose=build,indexing', [b'build,indexing']),
            self.subscribe(b'/commits?purpose=build&purpose=indexing', [b'build', b'indexing']),
            self.subscribe(b'/commits?purpose=*', [b'*'], accept='text/event-stream'),
        ]
        request, response = self.publish(commit(purpose='indexing'))

        self.assertEqual(response, b'Ok')
        request.setHeader.assert_any_call('X-SVNPubSub-Notified', '4')
        plain.write.assert_not_called()
        build.write.assert_not_called()
        for subscriber in matching:
            self.assertIn(b'"purpose": "indexing"', subscriber.write.call_args.args[0])

    def test_commit_without_purpose_reaches_all_subscribers_unchanged(self):
        subscribers = [self.subscribe(b'/commits'), self.subscribe(b'/commits?purpose=build', [b'build'])]
        self.publish(commit())
        for subscriber in subscribers:
            self.assertEqual(json.loads(subscriber.write.call_args.args[0].rstrip(b'\n\0')), {'commit': commit()})

    def test_invalid_purpose_is_rejected(self):
        for purpose in ('', None, ['build']):
            with self.subTest(purpose=purpose):
                request, response = self.publish(commit(purpose=purpose))
                request.setResponseCode.assert_called_once_with(400)
                self.assertEqual(response, b'Invalid Purpose Value')

    def test_commits_url(self):
        self.assertEqual(commits_url('127.0.0.1', 2069, [None]), 'http://127.0.0.1:2069/commits')
        self.assertEqual(commits_url('127.0.0.1', 2069, ['a', 'b&c']), 'http://127.0.0.1:2069/commits?purpose=a,b%26c')


class BackgroundWorkerTestCase(unittest.TestCase):

    def test_jobs_with_the_same_revision_run_in_queue_order(self):
        worker = BackgroundWorker()
        worker.started = True  # Without starting the thread
        jobs = [BackgroundJob('a', 5, 5), BackgroundJob('b', 5, 5), BackgroundJob('c', 4, 4)]
        for job in jobs:
            worker.queue(job)
        self.assertEqual([worker.q.get()[-1].repo for _ in jobs], ['c', 'a', 'b'])


if __name__ == '__main__':
    unittest.main()
