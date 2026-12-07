# mqhole web

A browser version of `mqhole`: a static page that sends files and text through
LavinMQ over AMQP-over-WebSocket. It speaks the CLI's wire protocol, so a
browser can send to the CLI and the other way around.

## How it works

- The page connects to `/ws/amqp` with
  [amqp-client.js](https://github.com/cloudamqp/amqp-client.js) (vendored in
  `site/vendor/`). No build step.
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

The page's broker credentials, `mqhole`/`mqhole`, are public. LavinMQ is set up
from `deploy/lavinmq/` so that this user can do very little:

- It may only declare and consume `mqhole.v1.<64 hex>` queues and publish to
  the default exchange. It has no management access. There is no other user.
- Policy: queues are deleted after an hour unused, messages expire after an
  hour, and a queue holds at most 1 GiB (further publishes are rejected).
- Limits: 200 connections, 50 queues and 4 MiB messages. Publishers are blocked
  when less than 5 GiB of disk is free.
- Caddy forwards only WebSocket upgrades on `/ws/amqp`. LavinMQ's management
  UI and HTTP API are not reachable from outside the host.

The wormhole name works as the key to its queue: anyone who knows it can
receive. Leave encryption on for anything private.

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
certificate automatically. Running the script again deploys a new release;
LavinMQ is restarted only if its config changed.

To operate the broker:

```sh
aws ssm start-session --target <instance-id>
sudo docker compose -f /opt/mqhole/compose.yml exec lavinmq lavinmqctl list_queues
```

The management UI listens on the host's loopback interface only. Create an
admin user once on the instance:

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
cd web/deploy && SITE_ADDRESS=http://localhost docker compose up -d
cd web && npm install
npm test                 # protocol tests against ws://localhost/ws/amqp
npm run test:e2e         # two Chromium pages exchange files through http://localhost/
node test/peer.mjs send <name> <file> [passphrase]  # for testing against the CLI
```

For the CLI to reach the local broker, it needs the AMQP port. LavinMQ listens
on 127.0.0.1 inside its container, so run the CLI in the container's network
namespace:
`docker run --network container:mqhole-lavinmq-1 -e AMQP_URL=amqp://mqhole:mqhole@127.0.0.1 …`.
