# poker-msg
Poker Message-Notification System

This project provides a simple WebSocket based notification system. It ist required, to run the LAMP based application
komplexitaeter/poker. It will be run standalone on PHP-CLI and will be accessed from clientside under same protocol,
host and port as the LAMP resources. So additional configuration on webserver/proxy level ist needed, to forward ws/wss
calls to this server. Here is a simple example on nginx (to be modified based on your local system setup):

 ```
server {

    server_name localhost;
    listen 80;
    root /var/www/html/;
    index index.php;

    location ~ \.php$ {
        include snippets/fastcgi-php.conf;
        fastcgi_pass unix:/run/php/php-fpm.sock;
    }

    location /poker-msg {
        # Forward WS connections to the WS server
        proxy_pass http://127.0.0.1:8443;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_read_timeout 86400;
    }
}
 ```

To install this project on your server you might follow this example (Linux ubuntu). It is recommended, to have the following
packages up and running: php, composer, supervisor, git. Use e.g. apt-get to install them, also refer to http://socketo.me/docs pls 
and then follow this steps:

 ```
 mkdir /home/poker/msg #create document root e.g.
 mkdir /home/poker/logs #to place some logfiles later
 git clone -b master https://github.com/komplexitaeter/poker-msg /home/poker/msg #get sources from git
 cd /home/poker/msg
 composer install #download and build the required dependencies
 sudo touch /etc/supervisor/conf.d/poker-msg.conf
 sudo vi /etc/supervisor/conf.d/poker-msg.conf #example below
 sudo systemctl restart supervisor 
 sudo systemctl enable supervisor #might be done already
 ```

The server pings every client every 30 seconds and closes connections that did not answer the previous ping
(dead tabs, sleeping laptops, connections dropped by proxies). The interval can be changed with the environment
variable `POKER_MSG_KEEPALIVE` (seconds), e.g. `environment = POKER_MSG_KEEPALIVE="30"` in the supervisor config.

### Heartbeat (B-81)

Additionally every connection receives the text message `hb` every 30 seconds. Unlike ping/pong it is visible to the
page's JavaScript, so a client can tell that its connection is still alive. Clients must ignore unknown messages
(the board only reacts to messages containing `pull`). Interval: `POKER_MSG_HEARTBEAT` (seconds, `0` disables it).
Heartbeats are not logged.

### Notifications from the web server (B-81)

Besides the WebSocket port the server listens on a local UDP port for notifications from the PHP application:

* Address: `udp://127.0.0.1:8444` (always localhost; port via `POKER_MSG_NOTIFY_PORT`).
* Format: one datagram `pull:<team_id>`, e.g. `pull:Team_4b`. The team id has at most 80 printable ASCII characters
  without whitespace; anything else is ignored. Invalid datagrams are logged at most once per minute (with a count).
* Effect: every connection subscribed to that team receives `pull`, the only way to trigger a `pull`
  (B-93: the former browser message `push` is ignored like any unknown message). Notifications for the same team within 100 ms are merged: one `pull` at once, one more at
  the end of the 100 ms window (so the last change is always loaded).
  Notifications for teams without subscribers (neither WebSocket connections nor MCP waiters, B-151) are dropped
  and only counted (logged at most once per minute); only their time is kept for the race check of the wait endpoint.
  Waiters of the MCP wait endpoint (below) are woken together with the WebSocket subscribers.
* Fire and forget: no answer, no delivery guarantee. The sender never blocks, even if poker-msg is not running.
* Security: bound to 127.0.0.1 only, but **every local process (any user) can send**. The worst a local sender can do
  is trigger additional reloads. If the port cannot be bound (e.g. in use), the error is logged and the WebSocket
  server keeps running without this channel.
* Exclusive bind needs the PHP extension `sockets` (check: `php8.4 -m | grep sockets`). With it the port is bound
  without `SO_REUSEADDR`, so no other local process can bind the same port and read the notifications. Without it
  poker-msg falls back to `stream_socket_server()` (PHP always sets `SO_REUSEADDR` there) and logs a `WARNING`.

Sending from PHP:

 ```
 $sock = @stream_socket_client('udp://127.0.0.1:8444', $errno, $errstr);
 if ($sock !== false) { @fwrite($sock, 'pull:' . $team_id); fclose($sock); }
 ```

Test on the server: `printf 'pull:test' | nc -u -w1 127.0.0.1 8444` writes `New notification: pull for team '9f86d081'`
to the info log (B-159: team ids only as the first 8 hex of their sha256, `MsgServer::teamForLog()`; for `test`); `ss -ulpn | grep 8444` shows the listener.

### Reactions (B-110)

Principle: poker-msg is only the channel. It guarantees the format of a message (sender, recipient, form of the
code), delivery only within the sender's own team, and the rate limit. What a message means is settled between
sender and receiver (the boards); poker-msg knows no meanings and no data.

Reactions are sent directly over the WebSocket; nothing is stored, there is no PHP endpoint and no statistics.
Agents of the MCP server throw reactions through the internal endpoint `/_mcp_react/` (below, B-151) with the same
rules.

* Browser → server: `react:<from-mkey>:<to-mkey>:<code>`, e.g. `react:12:345:heart`. The connection must be
  subscribed (`subscribe:<team_id>`) before. The board sends `0` as `from` itself
  where it wants no sender (e.g. the anonymous nudge `react:0:<to-mkey>:nudge`).
* Server → browser: the same text `react:<from-mkey>:<to-mkey>:<code>`, sent at once (not merged) to **every**
  connection subscribed to the sender's team, **including the sender** (the board animates on this echo only).
* Validation: `from`/`to` 1-10 digits (`mkey`, `0` allowed), `code` 1-12 lower-case ASCII letters `a-z` that do not
  contain `pull` (older boards reload on any message containing `pull`), nothing else in the message. poker-msg does
  not know the codes: which codes exist and how they look is decided by the board alone (it ignores unknown codes),
  so new emojis need no poker-msg deployment. Invalid messages and messages from unsubscribed connections are
  dropped silently (short info log line without the message content).
* Rate limit (B-131): per connection, sliding windows over the forwarded reactions: at most **3 per second and 10 per
  minute** (`MsgServer::REACT_LIMITS`, window in seconds => max). Reactions
  above a limit are dropped with a log line naming the window. There is no limit per team.
* Daily quota (B-139): in addition, every thrower may throw **each code once per UTC day** (00:00 UTC, the board
  uses the same boundary; `MsgServer::REACT_DAILY_QUOTA`). The thrower is the `from`-mkey within its team, so the
  quota applies across all tabs/connections of the same person. `nudge` is exempt (`MsgServer::REACT_QUOTA_EXEMPT`),
  it only has the rate limit. Order of checks: format, rate limit, daily quota; dropped reactions count for neither.
  Counted in memory only (cleared on the first reaction of a new UTC day, reset by a restart), log line
  `.. ignored reaction 'heart' from 42 (daily quota)`.
* Log (B-131): only the validated code is logged, never `from`/`to` or anything else, e.g.
  `.. forwarded reaction 'thumbsup' to 5 connection(s) of team '<hash prefix>'` and
  `.. ignored reaction 'thumbsup' from 42 (rate limit 1s)` (or `1m`).
* `from` is not verified on the WebSocket (any team member could send in someone else's name and so also use up
  someone else's daily quota); acceptable for a fun feature. On the MCP path PHP sets `from` from the seat.
  poker-msg forwards `from` as it comes; it attaches no meaning to it.

### Drag messages (B-169)

Magic estimation: while a person drags an item across the table, the other boards of the team show it moving live.
poker-msg only relays these messages; nothing is stored, the drop itself goes through the PHP API (which then notifies
with `pull` as usual).

* Browser → server: `drag:<who>:<item>:<x>:<y>` while dragging and `drag:<who>:<item>:end` when the drag is over,
  e.g. `drag:12:345:480:120`. `who` = mkey of the dragging person (`0` = nobody, e.g. anonymous mode), `item` = item
  id, both 1-10 digits; `x`/`y` 1-4 digits (their meaning, e.g. per mille of the table, is settled between the
  boards). Nothing else in the message: only digits besides `drag:` and `end`, so never `pull`. The connection must be
  subscribed (`subscribe:<team_id>`).
* Server → browser: the same text, at once, to every **other** connection subscribed to the sender's team (no echo:
  the sender draws its own item itself). Not to other teams.
* Rate limit per connection, sliding window of 1 s over the forwarded drag messages: moves only while fewer than
  **15** were forwarded (`MsgServer::DRAG_MOVE_LIMIT`), `end` while fewer than **20** (`DRAG_END_LIMIT`), so the end
  of a drag arrives even after a burst. Independent of the reaction limits. Dropped messages count for nothing.
* Log: never one line per message (several per second per dragging person). Only counters, at most one line per
  minute: `drag: forwarded=812, rate=3, invalid=0, unsubscribed=0` - no content, mkeys or team.
* Like `from` of reactions, `who` is not verified; it only decides which name a board shows at the moving item.

### MCP wait endpoint (B-151)

Holds the open `wait_for_change` requests of the MCP server (poker repo, `docs/mcp-concept.md`, section 8), so no
PHP-FPM worker waits. PHP answers an unchanged `wait_for_change` with `X-Accel-Redirect: /_mcp_wait/...`; nginx
proxies that internal location to this endpoint, which hands the request back to PHP with another
`X-Accel-Redirect` when something happened. poker-msg never sees the request body or the client's headers
(`proxy_pass_request_body off`, `proxy_pass_request_headers off`) and keeps no data besides the waiters.

* Address: `http://127.0.0.1:8445` (always localhost; port via `POKER_MSG_HTTP_PORT`, `0` disables it). Plain
  HTTP/1.1 in the same process and event loop (Ratchet `HttpServer` on a second socket, no extra dependency).
* Request: `GET /_mcp_wait/<team-hash>/<checked>/<deadline>/<hop>`, nothing else (no query, no body needed):
  * `team-hash`: first 32 hex characters (lower case) of `sha256(<team_id>)`, the team id of `pull:<team_id>`;
  * `checked`: time in ms (13 digits) at which PHP computed the view;
  * `deadline`: end of the wait, Unix seconds (10 digits);
  * `hop`: `1`-`3`, the wait round within one MCP request (nginx allows at most 10 internal redirects).

  Anything else (other path or method) gets `400` without redirect.
* Answer: always `200`, `Content-Length: 0`, `Connection: close` and
  `X-Accel-Redirect: /_mcp_result/<deadline>/<hop>?r=<reason>` (deadline and hop as received), with `<reason>`:
  * `pull`: a pull notification for the team (same place and same 100 ms merging as the WebSocket `pull`);
    also at once if the last notification for that team came at or after `checked` (race: a change written while
    PHP was computing the view must not get lost; notification times are kept 10 s for every team, also without
    subscribers);
  * `timeout`: the deadline was reached (at once if it is already over; never held longer than 30 s);
  * `busy`: at once if `POKER_MSG_MCP_MAX_WAIT` waiters (default 2000) are already waiting.
* Client abort: nginx closes the upstream connection, the waiter is removed and its place is free again.
* Connections without complete HTTP headers after 5 s are closed (nginx sends them at once). An unexpected error
  while handling a request is caught, logged (class and place only) and closes only that connection.
* Log: only counters, once per minute if anything happened, e.g.
  `mcp_wait: waiting=3, started=40, pull=25, timeout=12, busy=0, aborted=1, invalid=0, react_ok=4, react_rate=0, react_quota=1`
  - never URIs, hashes, mkeys or team ids (`invalid` counts invalid wait and react requests).
* Security: bound to 127.0.0.1; a local process can call it, but only gets a header text back (the result location
  of nginx is `internal`). If the port cannot be bound, the error is logged and WebSocket and UDP keep running
  (nginx then answers via `@mcp_wait_failed`, PHP reports `busy`).

nginx (in the poker server block; the poker repo has the complete setup in `docs/mcp-concept.md`, section 8.4):

 ```
location ^~ /_mcp_wait/ {
    internal;
    proxy_pass http://127.0.0.1:8445;
    proxy_http_version 1.1;
    proxy_pass_request_body off;
    proxy_pass_request_headers off;
    proxy_set_header Content-Length "";
    proxy_read_timeout 35s;
    error_page 502 504 = @mcp_wait_failed;
}
 ```

Check on the server: `ss -ltnp | grep ':8445'`, and
`curl -si 127.0.0.1:8445/_mcp_wait/$(printf test | sha256sum | cut -c1-32)/$(date +%s%3N)/$(( $(date +%s) + 3 ))/1`
answers after 3 s with `X-Accel-Redirect: /_mcp_result/<deadline>/1?r=timeout`, or earlier with `r=pull` after
`printf 'pull:test' | nc -u -w1 127.0.0.1 8444`.

### MCP react endpoint (B-151)

The MCP tool `react` (poker repo, `docs/mcp-concept.md`, section 8.6) throws a reaction like the smiley on the web
board. PHP checks the seat, the recipient and the code and answers only with
`X-Accel-Redirect: /_mcp_react/...`; nginx proxies that internal location to the same listener as the wait endpoint
(`127.0.0.1:8445`), which answers at once (nothing is held) with another `X-Accel-Redirect` back to PHP.

* Request: `GET /_mcp_react/<team-hash>/<from-mkey>/<to-mkey>/<code>`, nothing else (no body, no headers needed),
  checked against `^/_mcp_react/[0-9a-f]{32}/[0-9]{1,10}/[0-9]{1,10}/[a-z]{1,12}$`:
  * `team-hash`: first 32 hex characters (lower case) of `sha256(<team_id>)`, as for `/_mcp_wait/`;
  * `from-mkey`: the thrower, **set by PHP from the seat of the caller** (never taken from the agent), 1-10 digits;
    PHP sends `0` for an anonymous nudge like the board does (then the rate limit is shared by all anonymous MCP
    throws of the team);
  * `to-mkey`: the recipient, 1-10 digits;
  * `code`: 1-12 lower-case letters `a-z`, must not contain `pull` (same check as the WebSocket path).

  All parts are plain ASCII from these character sets, so nothing is percent-encoded. Only the path is checked (a
  query string is ignored). Any other path or method gets `400` without redirect (nginx would pass it to the
  client; PHP validates before, so this only happens on a bug).
* Rules: exactly those of WebSocket reactions, same code: format, rate limit `REACT_LIMITS` (3/s, 10/min; here per
  team hash and `from`, as there is no connection), daily quota `REACT_DAILY_QUOTA` per code, thrower and UTC day
  (`nudge` exempt). The quota is counted per team hash and `from` for both paths, so a browser and an agent with the
  same mkey share it. Dropped reactions count for neither limit.
* Effect on `ok`: `react:<from-mkey>:<to-mkey>:<code>` goes to every WebSocket connection subscribed to the team
  (the hash of its subscribed team id matches), exactly like a WebSocket reaction. A team without subscribers gets
  `ok` as well (counted, nobody to deliver to).
* Answer: always `200`, `Content-Length: 0`, `Connection: close` and
  `X-Accel-Redirect: /_mcp_result/react?r=<outcome>&used=<codes>`:
  * `r`: `ok` (distributed), `rate` (rate limit hit, nothing counted) or `quota` (code already thrown today);
  * `used`: codes the thrower has thrown today (UTC) in this team, after this throw, sorted and comma-separated,
    empty if none (`used=`), e.g. `r=ok&used=cake,heart`. `nudge` is never listed. With `REACT_DAILY_QUOTA = 1`
    these are exactly the codes left for today = all codes minus `used`.
* Errors: an unexpected error is caught, logged (class and place only) and closes only that connection (nginx then
  answers `502`, i.e. `error_page 502 504` of the location applies). Not reachable at all: the same.
* Log: only the counters `react_ok`, `react_rate`, `react_quota` in the `mcp_wait:` line above, no line per
  reaction, no hashes, mkeys or codes.

nginx (in the poker server block, like `/_mcp_wait/`; the fallback location is up to the poker side):

 ```
location ^~ /_mcp_react/ {
    internal;
    proxy_pass http://127.0.0.1:8445;
    proxy_http_version 1.1;
    proxy_pass_request_body off;
    proxy_pass_request_headers off;
    proxy_set_header Content-Length "";
    proxy_read_timeout 5s;
    error_page 502 504 = @mcp_react_failed;
}
 ```

Check on the server:
`curl -si 127.0.0.1:8445/_mcp_react/$(printf test | sha256sum | cut -c1-32)/1/2/heart` answers
`X-Accel-Redirect: /_mcp_result/react?r=ok&used=heart`, the second call `r=quota&used=heart`.

Connections: every waiter is one socket in poker-msg (and two in nginx), so 2000 waiters fit next to the
WebSockets into `ulimit -n 20000` of the supervisor config.

### Environment variables

| Variable | Default | Meaning |
|---|---|---|
| `POKER_MSG_PORT` | `8443` | WebSocket port (127.0.0.1) |
| `POKER_MSG_KEEPALIVE` | `30` | ping interval in seconds |
| `POKER_MSG_HEARTBEAT` | `30` | `hb` interval in seconds, `0` = off |
| `POKER_MSG_NOTIFY_PORT` | `8444` | UDP notification port (127.0.0.1) |
| `POKER_MSG_HTTP_PORT` | `8445` | MCP wait and react endpoint (HTTP, 127.0.0.1), `0` = off (B-151) |
| `POKER_MSG_MCP_MAX_WAIT` | `2000` | maximum concurrent MCP waiters, more get `r=busy` (B-151) |

### Tests

`php tests/run-tests.php` (after `composer install`) starts the server on ports 18443-18448 and checks pull
distribution, UDP notifications, reactions, heartbeats, the MCP wait endpoint (wake on pull, race check, deadline,
`busy`, abort), the MCP react endpoint (`ok`/`rate`/`quota`, quota shared with WebSocket throws, distribution,
invalid paths, errors) and failing UDP/HTTP binds. Exit code 0 means all passed.

Here is an example supervisor config:
 ```
 [program:poker-msg]
command                 = bash -c "ulimit -n 10000; exec /usr/bin/php /home/poker/msg/bin/msg-server.php"
process_name            = poker-msg
numprocs                = 1
autostart               = true
autorestart             = true
user                    = root
stdout_logfile          = /home/poker/logs/poker-msg_info.log
stdout_logfile_maxbytes = 1MB
stderr_logfile          = /home/poker/logs/poker-msg_error.log
stderr_logfile_maxbytes = 1MB
 ```
