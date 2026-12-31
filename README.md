# broker

A small message broker that works with Kafka clients. It runs as a single server, stores messages on disk and has
no runtime dependencies besides Java 21.

It is a learning project, written from the public protocol documentation. It is not ready for production.

## What it does

- Creates topics with one or more partitions, and deletes them or only their oldest messages
- Stores messages from ordinary producers and confirms them once they are on disk
- Returns them in the same order, from any offset, and lets readers wait for new messages
- Lets consumers form groups, which share the partitions and remember how far they have read.
  Members with a fixed name (`group.instance.id`) can restart without disturbing the others
- Supports transactions: messages in several partitions, and the position of a reader, count together or not at all
- Deletes old messages by age or size, or keeps only the latest message of each key
- Can require encryption and passwords, and limits what each user may do
- Shows numbers about itself on a web page
- Accepts messages without compression and with gzip, snappy, lz4 or zstd
- Keeps every confirmed message when the process is killed, and removes half-written ones at the next start

## Build and run

You need JDK 21 and Maven.

```
mvn verify
java -jar target/broker.jar
```

The broker now listens on `127.0.0.1:9092` and stores its data in `./data`. For example, with Python and
`pip install confluent-kafka`:

```python
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

server = {"bootstrap.servers": "127.0.0.1:9092"}

admin = AdminClient(server)
admin.create_topics([NewTopic("hello", num_partitions=1, replication_factor=1)])["hello"].result()

producer = Producer(server)
producer.produce("hello", b"first message")
producer.flush()

consumer = Consumer(server | {"group.id": "readers", "auto.offset.reset": "earliest"})
consumer.subscribe(["hello"])
print(consumer.poll(10).value())
consumer.close()
```

## Settings

Pass settings as `--name=value`, or put `name=value` lines in a file and pass `--config=path`. Arguments win over
the file.

| Name | Default | Meaning |
|---|---|---|
| `listen.host` | `127.0.0.1` | Address to listen on |
| `listen.port` | `9092` | Port to listen on; 0 picks a free one |
| `advertised.host` | `listen.host` | Host that clients are told to connect to. Required when listening on `0.0.0.0` |
| `advertised.port` | `listen.port` | Port that clients are told to connect to |
| `data.dir` | `data` | Where topics and messages are stored |
| `segment.max.bytes` | `134217728` | A partition starts a new file when the current one would grow over this size |
| `disk.min.free.bytes` | `268435456` | Refuse new messages while the disk has less free space than this. Producers try again for a while, and it goes on by itself when there is more space. 0 turns this off |
| `flush` | `always` | `always` flushes messages to disk before confirming them. `interval` flushes in the background, which is faster, but **a power loss can lose confirmed messages** |
| `flush.interval.ms` | `1000` | How often `flush=interval` flushes |
| `retention.ms` | keep forever | Delete messages older than this |
| `retention.bytes` | keep forever | Delete the oldest messages of a partition that has more than this |
| `retention.check.interval.ms` | `60000` | How often old messages are deleted |
| `offsets.retention.ms` | keep forever | Forget the committed offsets of a consumer group that had no members and committed nothing for this long, counted from the start of the broker at the earliest |
| `transactional.id.expiration.ms` | `604800000` | Forget a `transactional.id` that was not used for this long, counted from the start of the broker at the earliest |
| `tls.keystore` | no encryption | PKCS #12 file with the private key and certificate of the broker. All clients then have to use TLS |
| `tls.keystore.password` | | Its password. Put this in the settings file, because other users of the machine can see arguments |
| `users.file` | everybody | Only users in this file may connect, see below |
| `permissions.file` | everything | What each user may do, see below |
| `metrics.port` | off | Serve numbers about the broker at `http://<metrics.host>:<metrics.port>/metrics`; 0 picks a free port |
| `metrics.host` | `127.0.0.1` | Address for that. It has no encryption and no login, and shows the names of topics and groups |
| `request.max.bytes` | `104857600` | Larger requests close the connection. Without messages, they can have at most a hundredth of Java's memory (`-Xmx`), or 1 MB if that is more |
| `connections.max` | `10000` | Further clients are turned away. Clients that did not log in yet can only take half of these |
| `connections.max.per.address` | no limit | Further clients from the same address are turned away |
| `client.max.bytes.per.second` | no limit | Let faster clients wait. It counts what all connections of a user send and read together, or of an address if there are no logins |
| `connections.max.idle.ms` | `600000` | Close a connection when its client sends nothing, or does not read its answers, for this long |
| `connections.max.login.ms` | `15000` | Close a connection when its client takes longer than this to log in or to agree on encryption |

Old messages are deleted in whole files, and the newest file of a partition always stays. So a partition can keep up
to `segment.max.bytes` more than the limits say. A topic can have its own `retention.ms` and `retention.bytes`, where
-1 means no limit.

A topic with `cleanup.policy=compact` keeps the latest message of each key instead, no matter how old it is. A message
without a value deletes its key, and disappears itself after a day. The newest file of a partition is never compacted,
and the others only when at least half of their data is new. Messages in transactions, or compressed with zstd, are
not compacted and do not replace older ones. What stays of a compressed batch is compressed with gzip afterwards.

No other topic settings are supported.

Two topics cannot have names that differ only in upper and lower case, because some systems would store them in the
same files.

### Encryption and logins

Create a key with the tool that comes with the JDK. The names after `SAN=` are those that clients connect to:

```
keytool -genkeypair -alias broker -keyalg RSA -dname CN=broker -ext "SAN=DNS:localhost,IP:127.0.0.1" -validity 365 -storetype PKCS12 -keystore broker.p12
keytool -exportcert -rfc -alias broker -keystore broker.p12 -file broker.pem
```

Start the broker with `tls.keystore=broker.p12` and `tls.keystore.password`. Clients need `broker.pem`, for example
as `ssl.ca.location`. Never give them the `.p12` file.

The certificate is valid for the number of days after `-validity`. The log warns every day during the last 30 of them.
The broker notices a new file within a second and uses it for new connections, without a restart.

This adds a user or changes the password. It asks for the password, and the file does not contain it:

```
java -jar target/broker.jar add-user users.txt ann
```

With `users.file=users.txt`, clients have to log in with `SCRAM-SHA-256`, or with `PLAIN` if the connection is
encrypted. The broker notices changes in the file within a second. To remove a user, delete the line. That also ends
the connections of this user, and so does a new password.

### Permissions

Every user may do everything, unless there is a `permissions.file`. It has one line for each user, and somebody who is
not in it may do nothing:

```
root: admin
shop: write orders, transaction shop-*
office: read orders, read logs-*, group office
```

| Right | Allows |
|---|---|
| `read <topic>` | Read messages, and find offsets |
| `write <topic>` | Write messages |
| `group <name>` | Take part in this consumer group, commit offsets for topics that the user may read, and see its members |
| `transaction <id>` | Write transactions with this `transactional.id` |
| `admin` | Everything, for example create, change and delete topics, or delete groups and messages |

A `*` at the end of a name stands for any text. Users only see topics that they may read or write. The broker notices
changes in this file too. If the new content has a mistake, the log says so and the old permissions stay.

### What is protected, and what is not

By default the broker only listens on `127.0.0.1`, so other computers cannot reach it. Before you change `listen.host`,
set `tls.keystore`, `users.file` and `permissions.file`.

These limits always apply, because clients can have bugs or bad intentions:

- Connections, requests, answers, consumer groups, committed offsets and transactions can only use a part of the memory
- Clients that send, read or log in too slowly are disconnected
- Clients that did not log in yet can only send small requests, and never take more than half of the connections
- New messages are refused before the disk is full

But there are gaps:

- Messages, committed offsets and the settings are not encrypted on the disk. Only the operating system protects them.
- Users with the right `admin` can create any number of topics, which needs memory and open files.
- Somebody with very many addresses can still take all places for clients that did not log in yet.
- Answers without messages, like the list of all topics, do not count towards any memory limit. With many thousand
  partitions, some hundred clients that ask for the list and never read it can use up the memory. Until their
  connections are closed, others get no answers.
- Only its author tested the security. Nobody else has reviewed it.

### Metrics

With `metrics.port=9100`, the page `http://127.0.0.1:9100/metrics` shows connections, memory, requests by type, the
offsets and size of each partition, and how many messages each consumer group has not read yet. The format is the one
of Prometheus, but it is also readable without tools.

## Supported requests

| Request | Versions |
|---|---|
| Produce | 3 to 8 |
| Fetch | 4 to 11 |
| ListOffsets | 1 to 5 |
| Metadata | 1 to 8 |
| OffsetCommit | 2 to 7 |
| OffsetFetch | 1 to 5 |
| FindCoordinator | 0 to 2 |
| JoinGroup | 0 to 5 |
| Heartbeat | 0 to 3 |
| LeaveGroup | 0 to 3 |
| SyncGroup | 0 to 3 |
| DescribeGroups | 0 to 4 |
| ListGroups | 0 to 2 |
| SaslHandshake | 1 |
| ApiVersions | 0 to 3 |
| CreateTopics | 2 to 4 |
| DeleteTopics | 1 to 3 |
| DeleteRecords | 0 to 1 |
| InitProducerId | 0 to 1 |
| AddPartitionsToTxn | 0 to 2 |
| AddOffsetsToTxn | 0 to 2 |
| EndTxn | 0 to 2 |
| TxnOffsetCommit | 0 to 3 |
| DescribeConfigs | 1 to 3 |
| DescribeLogDirs | 2 to 4 |
| SaslAuthenticate | 0 to 1 |
| CreatePartitions | 0 to 1 |
| DeleteGroups | 0 to 1 |
| IncrementalAlterConfigs | 0 |
| OffsetDelete | 0 |
| DescribeTransactions | 0 |
| ListTransactions | 0 to 1 |

## Limitations

- There is one server and no replication. If its disk is lost, the messages are lost.
- A producer that retries after a lost connection can store a message twice, unless it numbers its messages
  (`enable.idempotence`) or uses transactions.
- By default there are no limits for old messages, so the disk fills up eventually. Then new messages are refused.
- Looking up an offset by time does not find the exact message if it is compressed with zstd, only the right batch. So
  a reader can get a few older messages first.
- Encryption and logins are off by default, and nobody else has reviewed them. Do not make the broker reachable from
  the internet.
- Large requests and responses each use at most about a quarter of Java's memory (`-Xmx`). When it runs short, readers
  get fewer messages at once and senders wait. A single request or batch larger than that is still accepted, so give
  Java several times the size of the largest message.
- The members of consumer groups, their committed offsets, and transactions can each use at most about an eighth of
  Java's memory. New ones are refused once half of that is used, so that existing ones can go on. This is enough for
  some hundred thousand offsets per GB. `offsets.retention.ms` and `transactional.id.expiration.ms` make room again.
- All topics together can have about 100,000 partitions per GB of Java's memory, and always at least 10,000.
- To recognise repeated batches, each partition remembers up to 10,000 producers, and fewer if all partitions together
  need too much memory. The one that was silent the longest is forgotten first, and could then store a batch twice.
- On the same Windows computer, the Python client (librdkafka 2.16.0) reads large messages at only about 110 MB/s. It
  reaches 700 MB/s when the answers come half a millisecond later, so the client seems to handle early answers badly.
- Starting reads and checks every stored message, so it takes longer the more data there is.
- If a message in an older file is damaged, that partition stays unavailable. The log says which file it is.
- Development and testing happened on Windows so far, although Linux is the intended platform.

## Tests

`mvn verify` runs the Java tests. They compare the protocol with bytes written by hand from the documentation, and
the storage with a simple list in memory. They also damage log files at every byte and simulate power losses.

The checks in `src/test/python` start the built broker and use a real client:

```
pip install -r src/test/python/requirements.txt
python src/test/python/all.py                  # all of the following, with 20 rounds of crash.py
python src/test/python/hello.py                # connects and reads the supported versions
python src/test/python/topics.py               # creates topics, also across a restart
python src/test/python/delete.py               # deletes topics in use, and kills the broker meanwhile
python src/test/python/delete_messages.py      # deletes messages, and kills the broker afterwards
python src/test/python/messages.py             # 100,000 messages with each compression type
python src/test/python/concurrent_clients.py   # several producers and readers at the same time
python src/test/python/retention.py            # deletes old messages, and kills the broker meanwhile
python src/test/python/compact.py              # compacts topics, and kills the broker meanwhile
python src/test/python/groups.py               # consumer groups
python src/test/python/times.py                # finds messages by time
python src/test/python/memory.py               # many large messages, and clients that get stuck
python src/test/python/flood.py                # clients that want to use up all memory
python src/test/python/transactions.py         # copies messages exactly once, and kills the broker meanwhile
python src/test/python/tls.py                  # encrypted connections
python src/test/python/traffic.py              # slows down a client that is too fast
python src/test/python/login.py                # users and passwords
python src/test/python/permissions.py          # what users may do
python src/test/python/metrics.py              # numbers about the broker
python src/test/python/crash.py 200            # kills the broker 200 times and checks the data
```

`crash.py` prints a seed when it fails. Pass it as the second argument to repeat the same random decisions.

## Code

| Package | Responsibility |
|---|---|
| `broker.app` | Settings, startup and the metrics page |
| `broker.auth` | Users, how they prove who they are, and what they may do |
| `broker.net` | Connections, one virtual thread each, and splitting them into requests |
| `broker.protocol` | Reading requests and writing responses, for each version |
| `broker.handler` | What each request does |
| `broker.group` | Members and committed offsets of consumer groups |
| `broker.transaction` | Which transactions are open, and how each one ends |
| `broker.topic` | The list of topics, and the log of each partition |
| `broker.log` | Files on disk: segments, search by offset, recovery, compaction, journals |
