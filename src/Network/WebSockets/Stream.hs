--------------------------------------------------------------------------------
-- | Lightweight abstraction over an input/output stream.
{-# LANGUAGE CPP #-}
module Network.WebSockets.Stream
    ( Stream
    , makeStream
    , makeSocketStream
    , makeEchoStream
    , parse
    , parseBin
    , write
    , exclusively
    , close
    ) where

import           Control.Concurrent             (ThreadId, forkIOWithUnmask,
                                                 killThread, myThreadId)
#if defined(mingw32_HOST_OS)
import           Control.Concurrent             (forkIO)
import           Control.Exception              (mask)
#endif
import           Control.Concurrent.MVar        (MVar, newEmptyMVar, newMVar,
                                                 putMVar, readMVar, takeMVar,
                                                 withMVar)
import           Control.Concurrent.STM         (STM, TVar, atomically,
                                                 newTVarIO, readTVar, retry,
                                                 swapTVar, throwSTM, writeTVar)
import           Control.Exception              (SomeException, SomeAsyncException, throwIO, catch, try, fromException, mask_, onException, toException)
import           Control.Monad                  (forM_)
import qualified Data.Attoparsec.ByteString     as Atto
import qualified Data.Binary.Get                as BIN
import qualified Data.ByteString                as B
import qualified Data.ByteString.Lazy           as BL
import           Data.IORef                     (IORef, atomicModifyIORef',
                                                 newIORef, readIORef,
                                                 writeIORef)
import qualified Network.Socket                 as S
import qualified Network.Socket.ByteString      as SB (recv)

#if !defined(mingw32_HOST_OS)
import qualified Network.Socket.ByteString.Lazy as SBL (sendAll)
#else
import qualified Network.Socket.ByteString      as SB (sendAll)
#endif
import           System.IO.Error                (isResourceVanishedError)

import           Network.WebSockets.Types


--------------------------------------------------------------------------------
-- | State of the stream, with the input read but not yet parsed, newest chunk
-- first
data StreamState
    = Closed ![B.ByteString]  -- Remainder
    | Open   ![B.ByteString]  -- Buffer


--------------------------------------------------------------------------------
-- | Lightweight abstraction over an input/output stream.
data Stream = Stream
    { streamIn    :: IO (Maybe B.ByteString)
    , streamOut   :: (Maybe BL.ByteString -> IO ())
    , streamState :: !(IORef StreamState)
    , streamTurn  :: !(TVar Turn)
    }


--------------------------------------------------------------------------------
-- | Whose turn it is to write, see 'exclusively'.
data Turn
    = Free
    | Taken               -- ^ The thread that will write hasn't started yet
    | Writing !ThreadId
    | Over                -- ^ The stream was closed


--------------------------------------------------------------------------------
-- | Create a stream from a "receive" and "send" action. The following
-- properties apply:
--
-- - Regardless of the provided "receive" and "send" functions, reading and
--   writing from the stream will be thread-safe, i.e. this function will create
--   a receive and write lock to be used internally.
--
-- - Reading from or writing to a closed 'Stream' will always throw an
--   exception, even if the underlying "receive" and "send" functions do not
--   (we do the bookkeeping).
--
-- - Streams should always be closed.
makeStream
    :: IO (Maybe B.ByteString)         -- ^ Reading
    -> (Maybe BL.ByteString -> IO ())  -- ^ Writing
    -> IO Stream                       -- ^ Resulting stream
makeStream receive send = do
    ref         <- newIORef (Open [])
    receiveLock <- newMVar ()
    sendLock    <- newMVar ()
    turn        <- newTVarIO Free
    return $ Stream (receive' ref receiveLock) (send' ref sendLock) ref turn
  where
    closeRef :: IORef StreamState -> IO ()
    closeRef ref = atomicModifyIORef' ref $ \state -> case state of
        Open   buf -> (Closed buf, ())
        Closed buf -> (Closed buf, ())

    -- Throw a 'ConnectionClosed' is the connection is not 'Open'.
    assertOpen :: IORef StreamState -> IO ()
    assertOpen ref = do
        state <- readIORef ref
        case state of
            Closed _ -> throwIO ConnectionClosed
            Open   _ -> return ()

    receive' :: IORef StreamState -> MVar () -> IO (Maybe B.ByteString)
    receive' ref lock = withMVar lock $ \() -> do
        assertOpen ref
        mbBs <- onSyncException receive (closeRef ref)
        case mbBs of
            Nothing -> closeRef ref >> return Nothing
            Just bs -> return (Just bs)

    send' :: IORef StreamState -> MVar () -> (Maybe BL.ByteString -> IO ())
    send' ref lock mbBs = withMVar lock $ \() -> do
        case mbBs of
            Nothing -> closeRef ref
            Just _  -> assertOpen ref
        onSyncException (send mbBs) (closeRef ref)

    onSyncException :: IO a -> IO b -> IO a
    onSyncException io what =
        catch io $ \e -> do
            case fromException (e :: SomeException) :: Maybe SomeAsyncException of
                Just _  -> pure ()
                Nothing -> what *> pure ()
            throwIO e


--------------------------------------------------------------------------------
makeSocketStream :: S.Socket -> IO Stream
makeSocketStream socket = do
#if defined(mingw32_HOST_OS)
    pending <- newIORef Nothing
    makeStream (survivingInterrupt pending receive) send
#else
    makeStream receive send
#endif
  where
    receive = do
        bs <- try $ SB.recv socket 8192
        case bs of
            -- If the resource vanished, the socket was closed
            Left e | isResourceVanishedError e -> return Nothing
                   | otherwise                 -> throwIO e
            Right bs' | B.null bs'             -> return Nothing
                      | otherwise              -> return $ Just bs'

    send Nothing   = return ()
    send (Just bs) = do
#if !defined(mingw32_HOST_OS)
        SBL.sendAll socket bs
#else
        forM_ (BL.toChunks bs) (SB.sendAll socket)
#endif


#if defined(mingw32_HOST_OS)
--------------------------------------------------------------------------------
-- | With WinIO, a receive interrupted by an asynchronous exception can have
-- taken bytes off the socket and then drop them. Each receive here runs on a
-- thread of its own, and one that's interrupted leaves its result to the next.
survivingInterrupt
    :: IORef (Maybe (MVar (Either SomeException a))) -> IO a -> IO a
survivingInterrupt pending io = mask $ \restore -> do
    result <- readIORef pending >>= \p -> case p of
        Just r  -> return r
        Nothing -> do
            r <- newEmptyMVar
            _ <- forkIO $ try io >>= putMVar r
            writeIORef pending (Just r)
            return r
    x <- restore (readMVar result)
    writeIORef pending Nothing
    either throwIO return x
#endif


--------------------------------------------------------------------------------
makeEchoStream :: IO Stream
makeEchoStream = do
    mvar <- newEmptyMVar
    makeStream (takeMVar mvar) $ \mbBs -> case mbBs of
        Nothing -> putMVar mvar Nothing
        Just bs -> forM_ (BL.toChunks bs) $ \c -> putMVar mvar (Just c)


--------------------------------------------------------------------------------
-- | Read a chunk and record it in the stream state along with the input before
-- it, so that a parse interrupted by an async exception leaves everything it
-- read for the next one. Masked so the exception can't arrive between the read
-- and the record.
readChunk :: Stream -> [B.ByteString] -> IO (Maybe B.ByteString)
readChunk stream pending = mask_ $ do
    mbBs <- streamIn stream
    forM_ mbBs $ \bs -> writeIORef (streamState stream) (Open (bs : pending))
    return mbBs


--------------------------------------------------------------------------------
parseBin :: Stream -> BIN.Get a -> IO (Maybe a)
parseBin stream parser = do
    state <- readIORef (streamState stream)
    case state of
        Closed remainder
            | all B.null remainder -> return Nothing
            | otherwise            -> go (start remainder) remainder True
        Open buffer
            | all B.null buffer -> do
                mbBs <- readChunk stream []
                case mbBs of
                    Nothing -> do
                        writeIORef (streamState stream) (Closed [])
                        return Nothing
                    Just bs -> go (start [bs]) [bs] False
            | otherwise         -> go (start buffer) buffer False
  where
    start pending = BIN.runGetIncremental parser `BIN.pushChunks`
        BL.fromChunks (reverse pending)

    go (BIN.Done remainder _ x) _ closed = do
        writeIORef (streamState stream) $
            if closed then Closed [remainder] else Open [remainder]
        return (Just x)
    go (BIN.Partial f) pending closed
        | closed    = go (f Nothing) pending True
        | otherwise = do
            mbBs <- readChunk stream pending
            case mbBs of
                Nothing -> go (f Nothing) pending True
                Just bs -> go (f (Just bs)) (bs : pending) False
    go (BIN.Fail _ _ err) _ _ = throwIO (ParseException err)


parse :: Stream -> Atto.Parser a -> IO (Maybe a)
parse stream parser = do
    state <- readIORef (streamState stream)
    case state of
        Closed remainder
            | all B.null remainder -> return Nothing
            | otherwise            -> go (start remainder) remainder True
        Open buffer
            | all B.null buffer -> do
                mbBs <- readChunk stream []
                case mbBs of
                    Nothing -> do
                        writeIORef (streamState stream) (Closed [])
                        return Nothing
                    Just bs -> go (start [bs]) [bs] False
            | otherwise         -> go (start buffer) buffer False
  where
    start pending = Atto.parse parser (B.concat (reverse pending))

    go (Atto.Done remainder x) _ closed = do
        writeIORef (streamState stream) $
            if closed then Closed [remainder] else Open [remainder]
        return (Just x)
    go (Atto.Partial f) pending closed
        | closed    = go (f B.empty) pending True
        | otherwise = do
            mbBs <- readChunk stream pending
            case mbBs of
                Nothing -> go (f B.empty) pending True
                Just bs -> go (f bs) (bs : pending) False
    go (Atto.Fail _ _ err) _ _ = throwIO (ParseException err)


--------------------------------------------------------------------------------
write :: Stream -> BL.ByteString -> IO ()
write stream = streamOut stream . Just


--------------------------------------------------------------------------------
-- | Run an action that writes to the stream as one unit:
--
-- - Nothing else run this way writes to the stream meanwhile.
--
-- - Once it has started it finishes, even if the caller gets an asynchronous
--   exception. A frame says how long it is up front, so one cut short would
--   have the peer read whatever is sent next as the rest of it. The action
--   runs on a thread of its own; an interrupted caller stops waiting for it,
--   and the next caller waits until it is done.
--
-- - A caller interrupted while waiting for its turn has written nothing.
--
-- - 'close' ends a write that is still going, so closing never waits on a peer
--   that has stopped reading. Whoever was waiting for that write gets
--   'ConnectionClosed', as does anyone who asks for a turn afterwards.
--
-- The action must not call 'exclusively' on the same stream.
exclusively :: Stream -> IO a -> IO a
exclusively stream action = mask_ $ do
    -- Blocks, and so can be interrupted, only while another write is going.
    atomically $ do
        t <- readTVar turn
        case t of
            Free -> writeTVar turn Taken
            Over -> throwSTM ConnectionClosed
            _    -> retry
    done <- newEmptyMVar
    _ <- forkIOWithUnmask (\unmask -> do
        tid     <- myThreadId
        started <- atomically $ do
            t <- readTVar turn
            case t of
                Taken -> writeTVar turn (Writing tid) >> return True
                _     -> return False
        result  <- if started then try (unmask action) else return closed
        over    <- atomically giveBack
        putMVar done $ case result of
            Left _ | over -> closed
            _             -> result)
        `onException` atomically giveBack
    readMVar done >>= either throwIO return
  where
    turn = streamTurn stream

    closed :: Either SomeException a
    closed = Left (toException ConnectionClosed)

    -- Whether the stream was closed in the meantime
    giveBack :: STM Bool
    giveBack = do
        t <- readTVar turn
        case t of
            Over -> return True
            _    -> writeTVar turn Free >> return False


--------------------------------------------------------------------------------
close :: Stream -> IO ()
close stream = do
    turn <- atomically $ swapTVar (streamTurn stream) Over
    case turn of
        Writing tid -> killThread tid
        _           -> return ()
    streamOut stream Nothing
