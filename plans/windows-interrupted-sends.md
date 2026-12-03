# Check interrupted sends on Windows

Branch: `send-survives-interrupt` of `codedownio/websockets`.

The work on this branch was written and tested on Linux only. This plan is for
checking it on Windows, where sockets block differently. Read the whole plan
before starting. The goal is a report; fix things only where the plan says so.

## What the branch does

A WebSocket frame says how long it is up front. If a thread is killed or timed
out partway through writing a frame, whatever is sent next gets read by the
peer as the rest of that frame. The branch prevents that:

- `Stream.exclusively` (`src/Network/WebSockets/Stream.hs`) runs each send on a
  short-lived thread of its own. If the caller gets an asynchronous exception
  it stops waiting, and the write still finishes. One send runs at a time; a
  caller interrupted while waiting for its turn has written nothing.
- `Stream.close` ends a write that is still going, by calling `killThread` on
  the thread doing it, so that closing never waits on a peer that has stopped
  reading.
- `sendAll` (`src/Network/WebSockets/Connection.hs`) goes through
  `Stream.exclusively`.
- A second commit keeps input that an interrupted receive had already read
  (`readChunk` in `Stream.hs`).

## What is likely to differ on Windows

This comes from reading the source of `network-3.2.8.0`, not from running it.
Confirm or correct it.

- On Linux, a socket send that can't proceed waits in `threadWaitWrite`, and a
  thread waiting there can be killed. `Network/Socket/Buffer.hsc`, `sendBuf`,
  non-Windows branch.
- On Windows, `sendBuf` calls `writeRawBufferPtr` on a blocking socket. With
  the threaded runtime that is a blocking foreign call, and a thread inside a
  foreign call doesn't receive an asynchronous exception until the call
  returns.
- So on Windows, if a peer has stopped reading and a write is stuck in that
  call, `killThread` in `Stream.close` would itself wait. `Stream.close` would
  then hang, `runServer` would never reach its `S.close`, and the socket would
  never be closed. That is the main thing to find out.
- `makeSocketStream` has its own Windows branch (`forM_ (BL.toChunks bs)
  (SB.sendAll socket)`), which is otherwise untested.

GHC has two I/O managers on Windows. Run the tests with the default one, and
again with `+RTS --io-manager=native` if the GHC in use supports it, and say
whether the results differ.

## Steps

1. Install Stack and let it install the GHC for the resolver in `stack.yaml`
   (`system-ghc: true` is set there; pass `--no-system-ghc --install-ghc` if
   there is no matching GHC on the machine). Record the GHC and `network`
   versions used.

2. Build and run the tests:

   ```
   stack build --test --no-run-tests
   stack test
   ```

   The suite is built with `-threaded` and runs on all cores, one test at a
   time. It takes about 6 seconds on Linux. If a run hangs, stop it after two
   minutes and note which test it was in (run with `--ta "-t <name>"` to run
   one group or test).

3. Run the three groups that matter here on their own, ten times each, and
   record how many runs fail and with what message:

   ```
   stack test --ta "-t Interrupt"
   stack test --ta "-t Server"
   stack test --ta "-t Warp"
   ```

4. For any test that fails or hangs, find out why before going further. A
   test that hangs in `Stream.close` is the expected case described above;
   confirm it by checking where the threads are stuck, for example by adding
   temporary `hPutStrLn stderr` lines around `killThread` and `streamOut
   stream Nothing` in `close`.

## What to expect

On Linux, two tests fail for reasons unrelated to this work, and may fail on
Windows too:

- `ipv6 server` fails on machines without an IPv6 route.
- `RFC 6455, 5.5: Frame decoder shall fail if control frame payload length >
  125 bytes` fails on an error message that doesn't match.

The tests, by group:

- `Network.WebSockets.Interrupt.Tests` uses a transport made of STM variables,
  with no sockets. These should pass on Windows as they do on Linux. A failure
  here is a real bug in the design; report it with the seed the failure
  message names (`WEBSOCKETS_TEST_SEED=...`).
- `Network.WebSockets.Server.Tests`: `interrupted send`, `interrupted send,
  compressed` and `interrupted receive` use real sockets. `abandon a stalled
  client` is the one most likely to hang or fail on Windows.
- `Network.WebSockets.Warp.Tests`: `abandon a stalled client` and `warp times
  out a stalled send` are the other two most likely to hang or fail.

The tests with a stalled client send a 64 MB message to a client that doesn't
read. If Windows buffers all of that, the write never stalls and the test
isn't testing anything; check that the write does stall (the message says
`received all 67108864 bytes` when it didn't).

## If closing does hang on Windows

Report it first. Then try fixes, on Windows only, in this order, and stop at
the first one that makes every test pass:

1. In `close`, when a write was in progress, shut the socket down for writing
   before killing the thread, so that the blocked call returns. `close` only
   has the stream, not the socket, so this needs the socket stream to give
   `makeStream` a way to do that; keep it inside `Stream.hs`.
2. In `close`, don't wait for the kill to be delivered and don't wait for the
   stream's send lock when a write was in progress, and rely on the owner
   closing the socket straight afterwards (`runServer` and `runClient` both
   do) to end the blocked call. Check that the thread then does end: the
   tests' `assertNoWriters` only covers the STM transport, so add a check for
   the socket case.

Whatever is changed must leave behaviour on Linux as it is. Use `#if
defined(mingw32_HOST_OS)`, as `Stream.hs` already does, if the Windows code has
to differ. Put changes on a new branch off this one and don't push to
`send-survives-interrupt`.

## Report

- GHC, `network` and Windows versions, and which I/O managers were tried.
- For each of the three groups: runs passed out of ten, and the message of
  each distinct failure.
- Whether a blocked send on Windows can be interrupted by `killThread`, with
  how that was established.
- Whether `Stream.close` returns promptly when a write is stuck, and whether
  the socket gets closed.
- Any change made, as a diff, and the test results with it.
- Anything in this plan that turned out to be wrong.
