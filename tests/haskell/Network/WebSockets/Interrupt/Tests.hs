--------------------------------------------------------------------------------
-- | Sends whose caller gets an asynchronous exception, at every point of the
-- write. These run over a transport the test controls, which lets a chosen
-- number of pieces through and then stalls, so the exception lands exactly
-- where the test wants it.
{-# LANGUAGE OverloadedStrings   #-}
{-# LANGUAGE ScopedTypeVariables #-}
module Network.WebSockets.Interrupt.Tests
    ( tests
    ) where


--------------------------------------------------------------------------------
import           Control.Concurrent             (ThreadId, forkIO, killThread,
                                                 mkWeakThreadId, myThreadId,
                                                 threadDelay, yield)
import           Control.Concurrent.Async       (async, concurrently_,
                                                 forConcurrently, wait,
                                                 withAsync)
import           Control.Concurrent.MVar        (MVar, newEmptyMVar, putMVar,
                                                 readMVar)
import           Control.Concurrent.STM         (TQueue, TVar, atomically,
                                                 check, modifyTVar',
                                                 newTQueueIO, newTVarIO,
                                                 readTQueue, readTVar,
                                                 readTVarIO, retry, throwSTM,
                                                 writeTQueue, writeTVar)
import           Control.Exception              (AsyncException (..),
                                                 SomeException, catch,
                                                 fromException, mask_, throwIO,
                                                 try, uninterruptibleMask_)
import           Control.Monad                  (forM, forM_, forever,
                                                 replicateM, replicateM_, void,
                                                 when)
import qualified Data.ByteString                as B
import qualified Data.ByteString.Lazy           as BL
import qualified Data.ByteString.Lazy.Char8     as BL8
import           Data.IORef                     (IORef, atomicModifyIORef',
                                                 newIORef)
import           Data.Maybe                     (catMaybes, isJust)
import           Data.Tuple                     (swap)
import           GHC.Conc                       (ThreadStatus (..),
                                                 threadStatus)
import           System.Environment             (lookupEnv)
import           System.Mem                     (performMajorGC)
import           System.Mem.Weak                (Weak, deRefWeak)
import           System.Random                  (Random, StdGen, mkStdGen,
                                                 randomIO, randomR)
import           System.Timeout                 (timeout)
import           Test.Framework                 (Test, testGroup)
import           Test.Framework.Providers.HUnit (testCase)
import           Test.HUnit                     (Assertion, assertBool,
                                                 assertFailure, (@=?))


--------------------------------------------------------------------------------
import           Network.WebSockets
import           Network.WebSockets.Client      (streamToClientConnection)
import qualified Network.WebSockets.Stream      as Stream


--------------------------------------------------------------------------------
tests :: Test
tests = testGroup "Network.WebSockets.Interrupt.Tests"
    [ testCase "interrupt at every piece of a frame"     testEveryPiece
    , testCase "interrupt at every piece of a batch"     testEveryPieceOfBatch
    , testCase "interrupt while waiting for a send"      testWhileWaiting
    , testCase "send from a masked thread"               testMaskedSender
    , testCase "senders timing out on a stalled peer"    testStalledPeer
    , testCase "many senders timing out at random"       testManySenders
    , testCase "close at a random moment"                testCloseAtRandom
    , testCase "close racing the start and end of a send" testCloseRacingSend
    , testCase "close during an abandoned write"         testCloseAbandoned
    , testCase "close during a write still waited on"    testCloseWaited
    , testCase "send after close"                        testSendAfterClose
    , testCase "transport fails during a write"          testTransportFails
    , testCase "transport fails after an interrupt"      testFailsAfterInterrupt
    , testCase "stream dropped without close"            testDroppedStream
    ]


--------------------------------------------------------------------------------
-- | A one-way transport that hands bytes over in small pieces and stalls once
-- it has let through as many as the test allows.
data Pipe = Pipe
    { pipeAllowed :: TVar (Maybe Int)
    -- ^ How many pieces may pass in total, or no limit
    , pipeArrived :: TVar Int
    -- ^ Pieces a write has tried to hand over
    , pipePassed  :: TVar Int
    , pipeBroken  :: TVar Bool
    -- ^ Makes writes throw
    , pipeQueue   :: TQueue (Maybe B.ByteString)
    , pipeWriters :: TVar [Weak ThreadId]
    -- ^ Every thread that has written to the pipe
    }


--------------------------------------------------------------------------------
newPipe :: Maybe Int -> IO Pipe
newPipe allowed = Pipe
    <$> newTVarIO allowed <*> newTVarIO 0 <*> newTVarIO 0 <*> newTVarIO False
    <*> newTQueueIO <*> newTVarIO []


--------------------------------------------------------------------------------
pipeSend :: Pipe -> Maybe BL.ByteString -> IO ()
pipeSend pipe Nothing   = atomically $ writeTQueue (pipeQueue pipe) Nothing
pipeSend pipe (Just bl) = do
    weak <- myThreadId >>= mkWeakThreadId
    atomically $ modifyTVar' (pipeWriters pipe) (weak :)
    forM_ (pieces (BL.toStrict bl)) $ \piece -> do
        atomically $ modifyTVar' (pipeArrived pipe) (+ 1)
        atomically $ do
            broken <- readTVar (pipeBroken pipe)
            when broken $ throwSTM (userError "pipe broken")
            allowed <- readTVar (pipeAllowed pipe)
            passed  <- readTVar (pipePassed pipe)
            when (maybe False (passed >=) allowed) retry
            writeTQueue (pipeQueue pipe) (Just piece)
            writeTVar (pipePassed pipe) (passed + 1)
  where
    pieces bs
        | B.null bs = []
        | otherwise = let (x, y) = B.splitAt 512 bs in x : pieces y


--------------------------------------------------------------------------------
-- | A sending connection and a receiving one, joined by the pipe.
data Pair = Pair
    { pairPipe     :: Pipe
    , pairStream   :: Stream.Stream
    , pairSender   :: Connection
    , pairReceiver :: Connection
    }


--------------------------------------------------------------------------------
newPair :: Maybe Int -> IO Pair
newPair allowed = do
    pipe     <- newPipe allowed
    out      <- Stream.makeStream (return Nothing) (pipeSend pipe)
    in_      <- Stream.makeStream
        (atomically $ readTQueue $ pipeQueue pipe) (\_ -> return ())
    sender   <- streamToClientConnection out defaultConnectionOptions
    receiver <- streamToClientConnection in_ defaultConnectionOptions
    return $ Pair pipe out sender receiver


--------------------------------------------------------------------------------
-- | Fail rather than hang when something that should be quick isn't.
within :: String -> IO a -> IO a
within what io = timeout 5000000 io >>=
    maybe (assertFailure $ "timed out: " ++ what) return


--------------------------------------------------------------------------------
-- | Start a send on its own thread, keeping how it ended.
forkSend :: IO () -> IO (ThreadId, MVar (Either SomeException ()))
forkSend io = do
    result <- newEmptyMVar
    tid    <- forkIO $ try io >>= putMVar result
    return (tid, result)


--------------------------------------------------------------------------------
-- | Wait until a write is stuck trying to hand over piece number @n@.
waitArrived :: Pipe -> Int -> IO ()
waitArrived pipe n = within ("piece " ++ show n ++ " to arrive") $
    atomically $ readTVar (pipeArrived pipe) >>= check . (>= n)


--------------------------------------------------------------------------------
allowAll :: Pipe -> IO ()
allowAll pipe = atomically $ writeTVar (pipeAllowed pipe) Nothing


--------------------------------------------------------------------------------
-- | The threads that wrote to the pipe and haven't finished.
liveWriters :: Pipe -> IO Int
liveWriters pipe = do
    weaks <- readTVarIO (pipeWriters pipe)
    tids  <- catMaybes <$> mapM deRefWeak weaks
    statuses <- mapM threadStatus tids
    return $ length [() | s <- statuses, s /= ThreadFinished, s /= ThreadDied]


--------------------------------------------------------------------------------
-- | Every thread that wrote to the pipe ends.
assertNoWriters :: Pipe -> IO ()
assertNoWriters pipe = go (200 :: Int)
  where
    go n = do
        live <- liveWriters pipe
        case live of
            0 -> return ()
            _ | n > 0     -> threadDelay 10000 >> go (n - 1)
              | otherwise -> assertFailure $
                    show live ++ " threads still writing to the pipe"


--------------------------------------------------------------------------------
assertKilled :: Either SomeException () -> Assertion
assertKilled (Left e) | Just ThreadKilled <- fromException e = return ()
assertKilled r = assertFailure $ "expected ThreadKilled, got " ++ show r


--------------------------------------------------------------------------------
assertClosed :: Either SomeException () -> Assertion
assertClosed (Left e) | Just ConnectionClosed <- fromException e = return ()
assertClosed r = assertFailure $ "expected ConnectionClosed, got " ++ show r


--------------------------------------------------------------------------------
receiveAll :: Connection -> Int -> IO [BL.ByteString]
receiveAll conn n = within ("receiving " ++ show n ++ " messages") $
    replicateM n (receiveData conn)


--------------------------------------------------------------------------------
-- | Compare messages without printing kilobytes of payload when they differ.
shouldBeMessages :: [BL.ByteString] -> [BL.ByteString] -> Assertion
shouldBeMessages expected received = map describe expected @=? map describe received
  where
    describe bs
        | BL.length bs <= 16 = show bs
        | otherwise          = show (BL.length bs) ++ " bytes, sum " ++
            show (BL.foldl' (\acc w -> acc + fromIntegral w) (0 :: Int) bs)


--------------------------------------------------------------------------------
-- | Run a test that makes random choices, naming the seed they came from if it
-- fails. Setting @WEBSOCKETS_TEST_SEED@ makes the same choices again. How the
-- threads interleave still differs from run to run, so a failure may take
-- several runs to show up again.
seeded :: (Int -> Assertion) -> Assertion
seeded test = do
    seed <- lookupEnv "WEBSOCKETS_TEST_SEED" >>= maybe randomIO (return . read)
    test seed `catch` \(e :: SomeException) -> assertFailure $
        "with WEBSOCKETS_TEST_SEED=" ++ show seed ++ ": " ++ show e


--------------------------------------------------------------------------------
-- | A source of random choices. Each thread gets its own, so what one thread
-- draws doesn't depend on when the others run.
newGen :: Int -> IO (IORef StdGen)
newGen = newIORef . mkStdGen


--------------------------------------------------------------------------------
draw :: Random a => IORef StdGen -> (a, a) -> IO a
draw gen range = atomicModifyIORef' gen (swap . randomR range)


--------------------------------------------------------------------------------
big :: BL.ByteString
big = BL.fromStrict $ B.pack $ take 4000 $ cycle [0 .. 250]


--------------------------------------------------------------------------------
-- | How many pieces a send takes to cross the pipe.
countPieces :: (Connection -> IO ()) -> IO Int
countPieces send' = do
    pair <- newPair Nothing
    send' (pairSender pair)
    readTVarIO (pipePassed $ pairPipe pair)


--------------------------------------------------------------------------------
-- | Kill the sender when the transport has taken @i@ pieces and stalled, for
-- every @i@. Whatever the point, the caller is interrupted promptly, the
-- messages arrive whole and the next send comes after them.
interruptEverywhere :: (Connection -> IO ()) -> [BL.ByteString] -> Assertion
interruptEverywhere send' expected = do
    n <- countPieces send'
    assertBool "send should take several pieces" (n > 3)
    forM_ [0 .. n - 1] $ \i -> do
        pair <- newPair (Just i)
        let pipe = pairPipe pair

        (sender, result) <- forkSend $ send' (pairSender pair)
        waitArrived pipe (i + 1)
        within "killing the sender" $ killThread sender
        within "the sender to end" (readMVar result) >>= assertKilled

        (_, after) <- forkSend $ sendTextData (pairSender pair) ("after" :: BL.ByteString)
        allowAll pipe
        within "the next send" (readMVar after) >>= (Right () @=?) . either (Left . show) Right
        received <- receiveAll (pairReceiver pair) (length expected + 1)
        (expected ++ ["after"]) `shouldBeMessages` received

        Stream.close (pairStream pair)
        assertNoWriters pipe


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
-- | Sending with asynchronous exceptions masked, as inside the release of a
-- 'Control.Exception.bracket', behaves the same: it goes through, and while it
-- waits on a stalled peer it can still be interrupted without cutting the
-- frame short.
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
-- | Senders that give up on a peer that has stopped reading don't pile up: one
-- write is in progress and the rest have sent nothing.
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
-- | Several threads send through a slow transport, each send given a random
-- time before it is interrupted. Everything that arrives is a whole message,
-- each thread's messages arrive in the order it sent them, and every send
-- that returned normally arrived.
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
-- | Let a piece through every so often.
pump :: Pipe -> IO ()
pump pipe = forever $ do
    atomically $ modifyTVar' (pipeAllowed pipe) (fmap (+ 1))
    threadDelay 100


--------------------------------------------------------------------------------
-- | A message that says which thread sent it, where in that thread's sequence,
-- and what the rest of it should be.
message :: Int -> Int -> Int -> BL.ByteString
message t i size =
    BL8.pack (show (t, i, size)) `BL.append`
    BL.replicate (fromIntegral size) (fromIntegral (t + i))


--------------------------------------------------------------------------------
-- | The thread and sequence number of a message, if it arrived undamaged.
parseMessage :: BL.ByteString -> Maybe (Int, Int)
parseMessage bs = case reads (BL8.unpack bs) of
    [((t, i, size), _)] | bs == message t i size -> Just (t, i)
    _                                            -> Nothing


--------------------------------------------------------------------------------
-- | Many short rounds of senders timing out at random while the stream is
-- closed at a random moment, sometimes from two threads at once, over a
-- transport that is either slow or has stopped. Whatever the timing: closing
-- and the senders finish promptly, senders see nothing but 'ConnectionClosed',
-- no thread is left, and what arrived before the close is whole messages, in
-- order, including every send that returned normally.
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
        msg <- try (receiveData conn)
        case msg of
            Right bs                       -> collect conn (bs : acc)
            Left (_ :: ConnectionException) -> return (reverse acc)


--------------------------------------------------------------------------------
-- | Close the stream just as a send starts or just as it finishes, many times
-- over, to land in the few instructions between one step of a send and the
-- next. The close returns, the send either went through or was told the
-- stream is closed, and no thread is left.
testCloseRacingSend :: Assertion
testCloseRacingSend = seeded $ \seed -> newGen seed >>= \gen -> replicateM_ 20000 $ do
    stalled <- draw gen (False, True)
    spins   <- draw gen (0, 60 :: Int)
    pair    <- newPair (if stalled then Just 0 else Nothing)

    sender <- async $ try $ sendBinaryData (pairSender pair) ("hello" :: BL.ByteString)
    replicateM_ spins yield
    within "closing the stream" $ Stream.close (pairStream pair)
    sent <- within "the sender to end" $ wait sender
    case sent of
        Right ()                    -> return ()
        Left e | isClosed e         -> return ()
               | otherwise          -> assertFailure $ "send ended with " ++ show e
    assertNoWriters (pairPipe pair)
  where
    isClosed e = case fromException e of
        Just ConnectionClosed -> True
        _                     -> False


--------------------------------------------------------------------------------
-- | Closing the stream doesn't wait for a write that a stalled peer is holding
-- up, and the thread doing that write ends.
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
-- | An error from the transport reaches the sender, and later sends fail
-- instead of writing after half a frame.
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
-- | A stream that was used and then dropped without being closed leaves no
-- thread behind.
testDroppedStream :: Assertion
testDroppedStream = do
    pipe <- do
        pair <- newPair Nothing
        sendBinaryData (pairSender pair) big
        return (pairPipe pair)
    performMajorGC
    assertNoWriters pipe
