#  Copyright (c) 2024 Original Author(s), PhonePe India Pvt. Ltd.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

import argparse
import sys

import requests
from requests.packages.urllib3.exceptions import InsecureRequestWarning

requests.packages.urllib3.disable_warnings(InsecureRequestWarning)

def get_index_stats(url, username, password, prefix):
    response = requests.get(
        f"{url}/_cat/shards/{prefix}*?v&h=i,s,p,d,node,sto,idto,sqg,sql,sqm&format=json",
        auth=(username, password),
        verify=False,
        timeout=30,
    )
    if response.status_code == 200:
        return response.json()
    else:
        raise Exception(f"Error fetching index statistics from {url}: {response.status_code} - {response.text}")


def compare_result(source_stats, sink_stats):
    for i in source_stats:
        for j in sink_stats:
            if i['i'] == j['i'] and i['s'] == j['s'] and i['p'] == j['p'] == 'p':
                diff = str(int(i['sqg']) - int(j['sqg']))
                print("INDEX " + i['i'] + " shard : " + i['s'], i['p'] + " with sqg(source) " + ":" + i['sqg'] + " and sqg(sink): " + j['p'], j['sqg'] + " Diff: " + diff)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Check replication lag between ES clusters")
    parser.add_argument("--source-url", default="http://localhost:9200", help="Source ES URL")
    parser.add_argument("--sink-url", default="http://localhost:9200", help="Sink ES URL")
    parser.add_argument("--source-user", default="elastic", help="Source ES username")
    parser.add_argument("--source-password", default="{{password}}", help="Source ES password")
    parser.add_argument("--sink-user", default="elastic", help="Sink ES username")
    parser.add_argument("--sink-password", default="{{password}}", help="Sink ES password")
    parser.add_argument("--prefix", default="", help="Index prefix to check")

    args = parser.parse_args()

    try:
        source_stats = get_index_stats(args.source_url, args.source_user, args.source_password, args.prefix)
        sink_stats = get_index_stats(args.sink_url, args.sink_user, args.sink_password, args.prefix)
        compare_result(source_stats, sink_stats)
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)
