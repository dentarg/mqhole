# mqhole web

A browser version of `mqhole`: a static page that sends files and text through
LavinMQ over AMQP-over-WebSocket. It speaks the CLI's wire protocol, so a
browser can send to the CLI and the other way around.

## How it works

- The page connects to `/ws/amqp` with
  [amqp-client.js](https://github.com/cloudamqp/amqp-client.js) (vendored in
  `site/vendor/`), with credentials it gets from LavinMQ for the one queue
  it uses (`site/broker.js`, see below). No build step.
- `site/mqhole.js` implements the protocol from `src/mqhole/`: a header, chunk
  and end message per transfer on the durable queue
  `mqhole.v1.<sha256(name)>`, 128 KiB chunks, a window of 32 publisher
  confirms, and acknowledgement only after the whole transfer has arrived.
- Encryption uses WebCrypto with the CLI's scheme: PBKDF2-SHA256 (210,000
  iterations) and AES-256-GCM with the same nonce and associated data.
- The sender gets a link, `#name=…&passphrase=…`. The fragment is not sent to
  the server, and the receiving page removes it from the address bar.
- The send tab shows when a receiver is listening, using the queue's consumer
  count.
- A transfer that cannot be decrypted is left in the queue, so the receiver
  can enter the right passphrase and try again.

## Broker and security

The page's own login, `mqhole`/`mqhole`, is public, and has no permissions.
All it can do is request credentials from LavinMQ's
[grants](https://github.com/dentarg/lavinmq-fork/blob/credential-grants/docs/authentication.md#grants),
which are not in a LavinMQ release yet, so the deploy builds LavinMQ from the
`credential-grants` branch. `deploy/lavinmq/` defines two grants:

- `mqhole-send` may declare one `mqhole.v1.<64 hex>` queue and publish to it.
  `mqhole-receive` may declare it and consume from it.
- Each issues at most one live credential per queue, so a wormhole has one
  sender and one receiver. Whoever opens it first holds the role, until the
  credentials expire after an hour; anyone else gets 409, and the page says
  that another sender or receiver is using the wormhole.
- The page keeps its credentials in `sessionStorage`, so a reload reconnects
  instead of claiming the role again.
- Each answers at most 20 requests a minute from one IP address (Caddy passes
  the client's address on in `X-Forwarded-For`), then 429 until the minute is
  up. Up to 1000 credentials can be live at once.

The broker also limits what any wormhole can use:

- Policy: queues are deleted after an hour unused, messages expire after an
  hour, and a queue holds at most 1 GiB (further publishes are rejected).
- Limits: 200 connections, 50 queues and 4 MiB messages. Publishers are blocked
  when less than 5 GiB of disk is free.
- Caddy forwards only WebSocket upgrades on `/ws/amqp` and requests to
  `/api/grants/`. The rest of LavinMQ's HTTP API, and its management UI, are
  not reachable from outside the host.

The wormhole name works as the key to its queue: the first to receive with it
gets the transfers. Leave encryption on for anything private.

## Deploy

```sh
web/deploy/deploy                      # https://<elastic-ip>.sslip.io
web/deploy/deploy mqhole.example.com   # after pointing DNS at the Elastic IP
```

Requires the AWS CLI with credentials, plus jq. The region defaults to
`eu-north-1` (override with `AWS_REGION`).

The script creates or updates the `mqhole-web` CloudFormation stack: a
`t4g.small` Ubuntu 24.04 instance with an Elastic IP, ports 80 and 443 open,
SSM access and a bucket for releases. It then uploads a release (site,
`compose.yml`, Caddy and LavinMQ config) and runs `install.sh` on the instance
over SSM. Docker Compose runs LavinMQ and Caddy, and Caddy gets the TLS
certificate automatically. The first release builds LavinMQ from source on the
instance, which takes about half an hour; `install.sh` adds a swap file for it.

Running the script again deploys a new release. If LavinMQ's config changed,
LavinMQ starts over with empty data, because it loads definitions only into
objects that don't exist yet. That drops queued transfers and the admin user
below.

To operate the broker:

```sh
aws ssm start-session --target <instance-id>
sudo docker compose -f /opt/mqhole/compose.yml exec lavinmq lavinmqctl list_queues
```

The management UI listens on the host's loopback interface only. Create an
admin user on the instance (again after LavinMQ's config changes):

```sh
lavinmqctl() { sudo docker compose -f /opt/mqhole/compose.yml exec lavinmq lavinmqctl "$@"; }
lavinmqctl add_user admin "$(openssl rand -base64 24 | tee /dev/stderr)"
lavinmqctl set_user_tags admin administrator
```

Then forward the port with the
[Session Manager plugin](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html)
and open <http://localhost:15672/>:

```sh
aws ssm start-session --target <instance-id> \
  --document-name AWS-StartPortForwardingSession \
  --parameters portNumber=15672,localPortNumber=15672
```

To remove everything, empty the release bucket, then run
`aws cloudformation delete-stack --stack-name mqhole-web`.

## Development

```sh
cd web/deploy && SITE_ADDRESS=http://localhost docker compose up -d  # builds LavinMQ the first time
cd web && npm install
npm test                 # protocol tests against http://localhost/ (MQHOLE_URL)
npm run test:e2e         # three Chromium pages exchange files through http://localhost/
node test/peer.mjs send <name> <file> [passphrase]  # for testing against the CLI
```

The protocol tests also run against LavinMQ alone, which serves `/ws/amqp` and
`/api/grants/` itself: `MQHOLE_URL=http://127.0.0.1:15672/ npm test`.

For the CLI to reach the local broker, it needs credentials from a grant and
the AMQP port. LavinMQ listens on 127.0.0.1 inside its container, so run the
CLI in the container's network namespace:

```sh
queue=mqhole.v1.$(printf %s "$name" | sha256sum | cut -d' ' -f1)
curl -s -u mqhole:mqhole -d "{\"resource\": \"$queue\"}" http://localhost/api/grants/%2F/mqhole-receive
docker run --network container:mqhole-lavinmq-1 -e AMQP_URL=amqp://<username>:<password>@127.0.0.1 …
```
