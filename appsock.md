# Slow client can hold an appsock slot before the handler line is complete

## Symptom

With `maxappsockslimit 1`, a client that connects and sends `newsql` without the
trailing `\n` (or dribbles it slowly) holds the only slot indefinitely. Every other
client is denied (`Exhausted appsock connections ... denied-connection count=N`)
until the slow client goes away. It is never evicted.

Reproduced by an `appsock` stage in `tests/new_connection_grace.test` (since
removed, see Test status):

```
case: stage:appsock good client arrives at 200ms
slow client: still connected after 10014ms, 6 bytes dribbled
good client: rc:0 err: at 10729ms
good client: took longer than 2000ms
FAIL: stage:appsock delay:200ms good-client:failed slow-client:not evicted
```

This fails both before and after the newsql grace-timer change; it is not in
`plugins/newsql`.

## Why

`net/net_evbuffer.c`:

1. `do_read` reads whatever is available and looks at the first byte.
2. `should_reject_request` -> `check_appsock_limit` (`db/sqlinterfaces.c`) takes the
   slot (`active_appsock_conns++`) right there, on the first byte.
3. `do_appsock_evbuffer` searches the buffer for `\n` (or ` `). If the first read
   did not contain it, it returns 1.
4. The connection then falls to `handle_appsock`, the legacy sbuf2 path, which
   waits for the rest of the line.

At this point the connection counts against `maxappsockslimit` but has no
`sqlclntstate` on `lru_evbuffers`, so `close_lru_evbuffer` has nothing to evict and
new connections are rejected. There is no timeout bounding how long the line may
take.

## Open questions

- Should the slot be taken only once the handler line is complete (move
  `check_appsock_limit` after `do_appsock_evbuffer` finds the newline)?
- Or should a partial first line keep reading on the evbuffer path, with a deadline,
  instead of going to `handle_appsock`?
- Is anything still relying on `handle_appsock` receiving a partial first line?

## Test status

The `appsock` stage has been removed from `tests/new_connection_grace.test` for
now so the test passes; it only covers the newsql stages. To re-add it once this
is fixed, in `tests/tools/new_connection_grace.c`:

- add `APPSOCK` to `enum stage` / `stage_str`
- in `slow_client`, before sending `newsql\n`:
  `if (stage == APPSOCK) dribble(fd, NULL, "newsql", 6); /* never finish the line */`
- add `{APPSOCK, 200}` to `cases[]`

It should then be held to the same bar as the other stages: good client succeeds
within 2s and the slow client is evicted, but not before the grace period.
