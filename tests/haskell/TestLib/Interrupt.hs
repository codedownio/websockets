--------------------------------------------------------------------------------
{-# LANGUAGE OverloadedStrings #-}
module TestLib.Interrupt
    ( forkSend
    , receiveAll
    , big
    , interruptEverywhere
    , message
    , parseMessage
    ) where


--------------------------------------------------------------------------------
import           Control.Concurrent         (ThreadId, forkIO, killThread)
import           Control.Concurrent.MVar    (MVar, newEmptyMVar, putMVar,
                                             readMVar)
import           Control.Concurrent.STM     (readTVarIO)
import           Control.Exception          (SomeException, try)
import           Control.Monad              (forM_, replicateM)
import qualified Data.ByteString            as B
import qualified Data.ByteString.Lazy       as BL
import qualified Data.ByteString.Lazy.Char8 as BL8
import           Test.HUnit                 (Assertion, assertBool, (@=?))


--------------------------------------------------------------------------------
import           Network.WebSockets
import qualified Network.WebSockets.Stream  as Stream
import           TestLib.Assertions
import           TestLib.Pipe


--------------------------------------------------------------------------------
-- | Start a send on its own thread, keeping how it ended.
forkSend :: IO () -> IO (ThreadId, MVar (Either SomeException ()))
forkSend io = do
    result <- newEmptyMVar
    tid    <- forkIO $ try io >>= putMVar result
    return (tid, result)


--------------------------------------------------------------------------------
receiveAll :: Connection -> Int -> IO [BL.ByteString]
receiveAll conn n = within ("receiving " ++ show n ++ " messages") $
    replicateM n (receiveData conn)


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
-- | Kill the sender after every possible number of pieces: it stops promptly,
-- and messages arrive whole.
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
-- | A message naming its thread and its place in that thread's sequence.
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
