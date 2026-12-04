--------------------------------------------------------------------------------
module TestLib.Pipe
    ( Pipe (pipeAllowed, pipePassed, pipeBroken)
    , Pair (..)
    , newPair
    , waitArrived
    , allowAll
    , pump
    , liveWriters
    , assertNoWriters
    ) where


--------------------------------------------------------------------------------
import           Control.Concurrent        (ThreadId, mkWeakThreadId,
                                            myThreadId, threadDelay)
import           Control.Concurrent.STM    (TQueue, TVar, atomically, check,
                                            modifyTVar', newTQueueIO,
                                            newTVarIO, readTQueue, readTVar,
                                            readTVarIO, retry, throwSTM,
                                            writeTQueue, writeTVar)
import           Control.Monad             (forM_, forever, when)
import qualified Data.ByteString           as B
import qualified Data.ByteString.Lazy      as BL
import           Data.Maybe                (catMaybes)
import           GHC.Conc                  (ThreadStatus (..), threadStatus)
import           System.Mem.Weak           (Weak, deRefWeak)
import           Test.HUnit                (assertFailure)


--------------------------------------------------------------------------------
import           Network.WebSockets
import           Network.WebSockets.Client (streamToClientConnection)
import qualified Network.WebSockets.Stream as Stream
import           TestLib.Assertions


--------------------------------------------------------------------------------
-- | A one-way transport that passes small pieces and stalls after a set number.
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
-- | Let a piece through every so often.
pump :: Pipe -> IO ()
pump pipe = forever $ do
    atomically $ modifyTVar' (pipeAllowed pipe) (fmap (+ 1))
    threadDelay 100
