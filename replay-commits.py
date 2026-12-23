#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

SVNLOOK="/usr/bin/svnlook"
HOST="127.0.0.1"
PORT=2069

# Why the commits are replayed. Only subscribers configured with the same purpose
# get them. The server and the subscribers accept any name, i.e. adding a purpose
# requires changing only this list and the configuration of the subscribers.
PURPOSES = {
    'backup': 'dump the revisions',
    'thumbnail': 'generate thumbnails',
    'indexing': 'index the revisions',
    'build': 'build applications',
    'event': 'start event workflows',
}

import argparse
import sys

try:
    import simplejson as json
except ImportError:
    import json

import svnpubsub.util
import urllib.request, urllib.error, urllib.parse

def svnlook(cmd, **kwargs):
    args = [SVNLOOK] + cmd
    return svnpubsub.util.check_output(args, **kwargs)

def svnlook_uuid(repo):
    cmd = ["uuid", "--", repo]
    # Unifi parameters to all svnlook calls, ensures the return type is string (got bytes on Ubuntu 22.04 / Python 3.10)
    data = svnlook(cmd, universal_newlines=True).split("\n")
    return data[0].strip()

def svnlook_info(repo, revision):
    cmd = ["info", "-r", revision, "--", repo]
    data = svnlook(cmd, universal_newlines=True).split("\n")
    return {'author': data[0].strip(),
            'date': data[1].strip(),
            'log': "\n".join(data[3:]).strip()}

def svnlook_changed(repo, revision):
    cmd = ["changed", "-r", revision, "--", repo]
    lines = svnlook(cmd, universal_newlines=True).split("\n")
    changed = {}
    for line in lines:
        line = line.strip()
        if not line:
            continue
        (flags, filename) = (line[0:3], line[4:])
        changed[filename] = {'flags': flags}
    return changed

def svnlook_youngest(repo):
    cmd = ["youngest", repo]
    data = svnlook(cmd, universal_newlines=True).split("\n")
    return data[0].strip()

def check_server():
    # A server without support for purposes would send the commits to all subscribers.
    # It also fails to parse a query string, i.e. does not respond with an event stream.
    url = "http://%s:%d/commits?purpose=" % (HOST, PORT)
    try:
        urllib.request.urlopen(url, timeout=10).close()
    except urllib.error.HTTPError as e:
        sys.exit("The running svnpubsub server does not support purposes, upgrade and restart it (%s)." % e)
    except OSError as e:
        sys.exit("Failed to connect to the svnpubsub server: %s" % e)

def do_put(body):
    opener = urllib.request.build_opener(urllib.request.HTTPHandler)
    request = urllib.request.Request("http://%s:%d/commits" % (HOST, PORT), data=body)
    request.add_header('Content-Type', 'application/json')
    request.get_method = lambda: 'PUT'
    with opener.open(request) as response:
        # Number of subscribers that were sent the commit
        return int(response.headers['X-SVNPubSub-Notified'])

def do_process(repo, revision, purpose):
    print(f"{repo} (r{revision})...", end="")
    revision = revision.lstrip('r')
    i = svnlook_info(repo, revision)
    last_slash_index = repo.rindex("/")
    data = {
        'type': 'svn',
        'format': 1,
        'id': int(revision),
        'changed': {},
        'repository': svnlook_uuid(repo),
        'repositoryname': repo[last_slash_index + 1:],
        'committer': i['author'],
        'log': i['log'],
        'date': i['date'],
        'purpose': purpose,
    }
    data['changed'].update(svnlook_changed(repo, revision))
    body = str.encode(json.dumps(data))
    if not do_put(body):
        print("FAILED")
        sys.exit("No subscriber with purpose '%s', stopped at r%s." % (purpose, revision))
    print("OK")

def main(repo, from_rev, to_rev, purpose):
    check_server()
    for i in range(from_rev, to_rev + 1):
        do_process(repo, str(i), purpose)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='An SvnPubSub client to replay previous commits of a repository.')

    parser.add_argument('--repo', required=True, help='the repository name')
    parser.add_argument('--from-rev', required=True, help='the revision to start from')
    parser.add_argument('--to-rev', help='the revision to end at (default: HEAD)')

    parser.add_argument('--purpose', required=True, choices=PURPOSES,
                        help='only subscribers with this purpose get the commits: %s' %
                             ', '.join('%s (%s)' % p for p in PURPOSES.items()))

    args = parser.parse_args()

    repo = args.repo
    from_rev = int(args.from_rev)
    to_rev = int(args.to_rev or svnlook_youngest(repo))

    if from_rev < 1:
        parser.error("--from-rev must be greater than or equal to 1")

    if from_rev > to_rev:
        parser.error("--from-rev must be less than or equal to --to-rev")

    main(repo, from_rev, to_rev, args.purpose)


