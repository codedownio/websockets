--------------------------------------------------------------------------------
-- | Sends interrupted at every point of a write, over a transport that stalls
-- on cue.
{-# LANGUAGE OverloadedStrings #-}
module Network.WebSockets.Interrupt.Tests
    ( tests
    ) where


--------------------------------------------------------------------------------
import           Control.Concurrent             (killThread, threadDelay,
                                                 yield)
import           Control.Concurrent.Async       (async, concurrently_,
                                                 forConcurrently, wait,
                                                 withAsync)
import           Control.Concurrent.MVar        (readMVar)
import           Control.Concurrent.STM         (atomically, readTVarIO,
                                                 writeTVar)
import           Control.Exception              (fromException, mask_, throwIO,
                                                 try, uninterruptibleMask_)
import           Control.Monad                  (forM, forM_, replicateM,
                                                 replicateM_, void)
import qualified Data.ByteString.Lazy           as BL
import qualified Data.ByteString.Lazy.Char8     as BL8
import           Data.IORef                     (IORef)
import           Data.Maybe                     (catMaybes, isJust)
import           System.Mem                     (performMajorGC)
import           System.Random                  (StdGen)
import           System.Timeout                 (timeout)
import           Test.Framework                 (Test, testGroup)
import           Test.Framework.Providers.HUnit (testCase)
import           Test.HUnit                     (Assertion, assertBool,
                                                 assertFailure, (@=?))


--------------------------------------------------------------------------------
import           Network.WebSockets
import qualified Network.WebSockets.Stream      as Stream
import           TestLib.Assertions
import           TestLib.Interrupt
import           TestLib.Pipe
import           TestLib.Random


--------------------------------------------------------------------------------
tests :: Test
tests = testGroup "Network.WebSockets.Interrupt.Tests"
    [ testCase "interrupt at every piece of a frame"      testEveryPiece
    , testCase "interrupt at every piece of a batch"      testEveryPieceOfBatch
    , testCase "interrupt while waiting for a send"       testWhileWaiting
    , testCase "send from a masked thread"                testMaskedSender
    , testCase "senders timing out on a stalled peer"     testStalledPeer
    , testCase "many senders timing out at random"        testManySenders
    , testCase "close at a random moment"                 testCloseAtRandom
    , testCase "close racing the start and end of a send" testCloseRacingSend
    , testCase "close during an abandoned write"          testCloseAbandoned
    , testCase "close during a write still waited on"     testCloseWaited
    , testCase "send after close"                         testSendAfterClose
    , testCase "transport fails during a write"           testTransportFails
    , testCase "transport fails after an interrupt"       testFailsAfterInterrupt
    , testCase "stream dropped without close"             testDroppedStream
    ]


--------------------------------------------------------------------------------
testEveryPiece :: Assertion
testEveryPiece = interruptEverywhere (\conn -> sendBinaryData conn big) [big]


--------------------------------------------------------------------------------
testEveryPieceOfBatch :: Assertion
testEveryPieceOfBatch =
    interruptEverywhere (\conn -> sendBinaryDatas conn batch) batch
  where
    batch = [big, "small", BL.reverse big]


--------------------------------------------------------------------------------
-- | A sender interrupted while another send is in progress has sent nothing.
testWhileWaiting :: Assertion
testWhileWaiting = do
    pair <- newPair (Just 1)
    let pipe = pairPipe pair
        conn = pairSender pair

    (_, first) <- forkSend $ sendBinaryData conn big
    waitArrived pipe 2
    (waiting, result) <- forkSend $ sendTextData conn ("never" :: BL.ByteString)
    threadDelay 50000
    within "killing the waiting sender" $ killThread waiting
    within "the waiting sender to end" (readMVar result) >>= assertKilled

    allowAll pipe
    void $ within "the first send" (readMVar first)
    sendTextData conn ("after" :: BL.ByteString)
    received <- receiveAll (pairReceiver pair) 2
    [big, "after"] `shouldBeMessages` received

    Stream.close (pairStream pair)
    assertNoWriters pipe


--------------------------------------------------------------------------------
-- | A send from a masked thread, as in a 'Control.Exception.bracket' release,
-- behaves the same.
testMaskedSender :: Assertion
testMaskedSender = do
    pair <- newPair Nothing
    let pipe = pairPipe pair
        conn = pairSender pair

    mask_ $ sendBinaryData conn big
    uninterruptibleMask_ $ sendTextData conn ("uninterruptible" :: BL.ByteString)
    receiveAll (pairReceiver pair) 2 >>= ([big, "uninterruptible"] `shouldBeMessages`)

    passed <- readTVarIO (pipePassed pipe)
    atomically $ writeTVar (pipeAllowed pipe) (Just $ passed + 1)
    (sender, result) <- forkSend $ mask_ $ sendBinaryData conn big
    waitArrived pipe (passed + 2)
    within "killing the masked sender" $ killThread sender
    within "the masked sender to end" (readMVar result) >>= assertKilled

    allowAll pipe
    sendTextData conn ("after" :: BL.ByteString)
    receiveAll (pairReceiver pair) 2 >>= ([big, "after"] `shouldBeMessages`)

    Stream.close (pairStream pair)
    assertNoWriters pipe


--------------------------------------------------------------------------------
-- | Senders giving up on a stalled peer don't pile up behind one write.
testStalledPeer :: Assertion
testStalledPeer = do
    pair <- newPair (Just 0)
    let pipe = pairPipe pair
        conn = pairSender pair

    results <- forM [0 :: Int .. 19] $ \i ->
        timeout 10000 $ sendTextData conn (BL8.pack $ show i)
    replicate 20 Nothing @=? results
    liveWriters pipe >>= (1 @=?)

    allowAll pipe
    sendTextData conn ("after" :: BL.ByteString)
    received <- receiveAll (pairReceiver pair) 2
    ["0", "after"] `shouldBeMessages` received

    Stream.close (pairStream pair)
    assertNoWriters pipe


--------------------------------------------------------------------------------
-- | Senders interrupted at random over a slow transport: what arrives is whole,
-- in order, and includes every send that returned.
testManySenders :: Assertion
testManySenders = seeded $ \seed -> do
    pair <- newPair (Just 0)
    let pipe = pairPipe pair
        conn = pairSender pair

    finished <- withAsync (pump pipe) $ \_ ->
        forConcurrently [0 .. threads - 1] $ \t -> do
            gen <- newGen (seed * threads + t)
            forM [0 .. sends - 1] $ \i -> do
                size   <- draw gen (0, 3000)
                micros <- draw gen (0, 3000)
                sent   <- timeout micros $ sendBinaryData conn (message t i size)
                return [(t, i) | sent == Just ()]
    allowAll pipe
    sendBinaryData conn ("end" :: BL.ByteString)
    received <- within "receiving every message" $ collect (pairReceiver pair)
    let arrived = map parseMessage received
    assertBool "a message arrived damaged" (all isJust arrived)
    forM_ [0 .. threads - 1] $ \t ->
        let mine = [i | Just (t', i) <- arrived, t' == t]
        in assertBool "messages out of order" (and $ zipWith (<) mine (drop 1 mine))
    assertBool "a finished send didn't arrive"
        (all (`elem` catMaybes arrived) (concat $ concat finished))

    Stream.close (pairStream pair)
    assertNoWriters pipe
  where
    threads = 8 :: Int
    sends   = 40 :: Int

    collect conn = do
        msg <- receiveData conn
        if msg == "end" then return [] else (msg :) <$> collect conn


--------------------------------------------------------------------------------
-- | Senders timing out at random while the stream is closed at a random moment:
-- everything ends promptly, and what arrived is whole and in order.
testCloseAtRandom :: Assertion
testCloseAtRandom = seeded $ \seed -> newGen seed >>= \gen -> replicateM_ 300 $ do
    allowed    <- draw gen (0, 30)
    stalled    <- draw gen (False, True)
    twice      <- draw gen (False, True)
    closeAfter <- draw gen (0, 4000)
    seeds      <- replicateM 4 $ draw gen (minBound, maxBound)
    pair       <- newPair (Just allowed)
    let pipe      = pairPipe pair
        conn      = pairSender pair
        closing   = Stream.close (pairStream pair)
        transport = if stalled then return () else pump pipe

    receiver <- async $ collect (pairReceiver pair) []
    finished <- withAsync transport $ \_ -> do
        senders <- forM (zip [0 ..] seeds) $ \(t, s) -> async $ do
            own <- newGen s
            sender own conn t 0 []
        threadDelay closeAfter
        within "closing the stream" $
            if twice then concurrently_ closing closing else closing
        within "the senders to end" $ mapM wait senders
    assertNoWriters pipe

    arrived <- map parseMessage <$> within "the receiver to end" (wait receiver)
    assertBool "a message arrived damaged" (all isJust arrived)
    forM_ [0 .. 3] $ \t ->
        let mine = [i | Just (t', i) <- arrived, t' == t]
        in assertBool "messages out of order" (and $ zipWith (<) mine (drop 1 mine))
    assertBool "a finished send didn't arrive"
        (all (`elem` catMaybes arrived) (concat finished))
  where
    -- The sends that returned normally, until the stream is closed
    sender :: IORef StdGen -> Connection -> Int -> Int -> [(Int, Int)]
           -> IO [(Int, Int)]
    sender gen conn t i acc
        | i >= 30   = return acc
        | otherwise = do
            size   <- draw gen (0, 3000)
            micros <- draw gen (0, 2000)
            sent   <- try $ timeout micros $ sendBinaryData conn (message t i size)
            case sent of
                Right (Just ())       -> sender gen conn t (i + 1) ((t, i) : acc)
                Right Nothing         -> sender gen conn t (i + 1) acc
                Left ConnectionClosed -> return acc
                Left e                -> throwIO e

    -- Everything received until the connection ends
    collect :: Connection -> [BL.ByteString] -> IO [BL.ByteString]
    collect conn acc = do
        try (receiveData conn) >>= \case
            Right bs                       -> collect conn (bs : acc)
            Left (_ :: ConnectionException) -> return (reverse acc)


--------------------------------------------------------------------------------
-- | Close just as a send starts or finishes: the close returns, and the send
-- either went through or got 'ConnectionClosed'.
testCloseRacingSend :: Assertion
testCloseRacingSend = seeded $ \seed -> newGen seed >>= \gen -> replicateM_ 20000 $ do
    stalled <- draw gen (False, True)
    spins   <- draw gen (0, 60 :: Int)
    pair    <- newPair (if stalled then Just 0 else Nothing)

    sender <- async $ try $ sendBinaryData (pairSender pair) ("hello" :: BL.ByteString)
    replicateM_ spins yield
    within "closing the stream" $ Stream.close (pairStream pair)
    within "the sender to end" (wait sender) >>= \case
        Right ()                    -> return ()
        Left e | isClosed e         -> return ()
               | otherwise          -> assertFailure $ "send ended with " ++ show e
    assertNoWriters (pairPipe pair)
  where
    isClosed e = case fromException e of
        Just ConnectionClosed -> True
        _                     -> False


--------------------------------------------------------------------------------
-- | Closing doesn't wait for a write a stalled peer is holding up.
testCloseAbandoned :: Assertion
testCloseAbandoned = do
    pair <- newPair (Just 1)
    let pipe = pairPipe pair

    (sender, result) <- forkSend $ sendBinaryData (pairSender pair) big
    waitArrived pipe 2
    killThread sender
    within "the sender to end" (readMVar result) >>= assertKilled

    within "closing the stream" $ Stream.close (pairStream pair)
    assertNoWriters pipe


--------------------------------------------------------------------------------
-- | A sender still waiting on its write when the stream is closed is told so.
testCloseWaited :: Assertion
testCloseWaited = do
    pair <- newPair (Just 1)
    let pipe = pairPipe pair

    (_, result) <- forkSend $ sendBinaryData (pairSender pair) big
    waitArrived pipe 2

    within "closing the stream" $ Stream.close (pairStream pair)
    within "the sender to end" (readMVar result) >>= assertClosed
    assertNoWriters pipe


--------------------------------------------------------------------------------
testSendAfterClose :: Assertion
testSendAfterClose = do
    pair <- newPair Nothing
    sendBinaryData (pairSender pair) big
    Stream.close (pairStream pair)

    replicateM_ 3 $
        within "sending on a closed stream"
            (try $ sendBinaryData (pairSender pair) big) >>= assertClosed
    assertNoWriters (pairPipe pair)


--------------------------------------------------------------------------------
-- | A transport error reaches the sender, and later sends fail.
testTransportFails :: Assertion
testTransportFails = do
    pair <- newPair (Just 1)
    let pipe = pairPipe pair

    (_, result) <- forkSend $ sendBinaryData (pairSender pair) big
    waitArrived pipe 2
    atomically $ writeTVar (pipeBroken pipe) True
    failed <- within "the sender to end" (readMVar result)
    Left "user error (pipe broken)" @=? either (Left . show) Right failed

    within "sending on a broken stream"
        (try $ sendBinaryData (pairSender pair) big) >>= assertClosed

    Stream.close (pairStream pair)
    assertNoWriters pipe


--------------------------------------------------------------------------------
-- | The same when nobody is waiting on the write that fails.
testFailsAfterInterrupt :: Assertion
testFailsAfterInterrupt = do
    pair <- newPair (Just 1)
    let pipe = pairPipe pair

    (sender, result) <- forkSend $ sendBinaryData (pairSender pair) big
    waitArrived pipe 2
    killThread sender
    within "the sender to end" (readMVar result) >>= assertKilled

    atomically $ writeTVar (pipeBroken pipe) True
    within "sending on a broken stream"
        (try $ sendBinaryData (pairSender pair) big) >>= assertClosed

    Stream.close (pairStream pair)
    assertNoWriters pipe


--------------------------------------------------------------------------------
-- | A stream dropped without being closed leaves no thread behind.
testDroppedStream :: Assertion
testDroppedStream = do
    pipe <- do
        pair <- newPair Nothing
        sendBinaryData (pairSender pair) big
        return (pairPipe pair)
    performMajorGC
    assertNoWriters pipe
