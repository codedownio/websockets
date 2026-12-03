--------------------------------------------------------------------------------
-- | Interrupted and abandoned sends on a connection served by warp, where the
-- library only gets a function that writes a chunk and can't see the socket.
-- The app is put on warp the same way the @wai-websockets@ package does it;
-- that package can't be used here because it depends on this one.
{-# LANGUAGE OverloadedStrings   #-}
{-# LANGUAGE ScopedTypeVariables #-}
module Network.WebSockets.Warp.Tests
    ( tests
    ) where


--------------------------------------------------------------------------------
import           Control.Concurrent             (forkIO, killThread,
                                                 threadDelay)
import           Control.Concurrent.MVar        (MVar, newEmptyMVar, putMVar,
                                                 takeMVar)
import           Control.Exception              (SomeException, bracket,
                                                 finally, try, tryJust)
import           Control.Monad                  (forM_, void)
import qualified Data.ByteString                as B
import qualified Data.ByteString.Lazy           as BL
import qualified Data.ByteString.Lazy.Char8     as BL8
import           Network.HTTP.Types             (status500)
import qualified Network.Wai                    as Wai
import qualified Network.Wai.Handler.Warp       as Warp
import           System.Timeout                 (timeout)
import           Test.Framework                 (Test, testGroup)
import           Test.Framework.Providers.HUnit (testCase)
import           Test.HUnit                     (Assertion, assertBool,
                                                 assertFailure, (@=?))


--------------------------------------------------------------------------------
import           Network.WebSockets
import           Network.WebSockets.Connection  (PendingConnection (..))
import qualified Network.WebSockets.Stream      as Stream


--------------------------------------------------------------------------------
tests :: Test
tests = testGroup "Network.WebSockets.Warp.Tests"
    [ testCase "interrupted send"                  testInterruptedSend
    , testCase "abandon a stalled client"          testAbandonStalledClient
    , testCase "warp times out a stalled send"     testWarpTimeout
    ]


--------------------------------------------------------------------------------
-- | A websockets app as a WAI application, over warp's raw response. The
-- 'MVar' is filled when warp's handler for the connection is done with it.
waiApp :: MVar () -> ServerApp -> Wai.Application
waiApp done app req respond = respond $ flip Wai.responseRaw backup $ \src sink ->
    bracket (mkStream src sink) ensureClose (app . pending)
        `finally` putMVar done ()
  where
    backup = Wai.responseLBS status500 [] "raw responses not supported"

    mkStream src sink = Stream.makeStream
        (do
            bs <- src
            return $ if B.null bs then Nothing else Just bs)
        (\mbBl -> case mbBl of
            Nothing -> return ()
            Just bl -> mapM_ sink (BL.toChunks bl))

    ensureClose = tryJust onConnectionException . Stream.close
    onConnectionException ConnectionClosed = Just ()
    onConnectionException _                = Nothing

    pending stream = PendingConnection
        { pendingOptions  = defaultConnectionOptions
        , pendingRequest  = RequestHead
            (Wai.rawPathInfo req `B.append` Wai.rawQueryString req)
            (Wai.requestHeaders req)
            (Wai.isSecure req)
        , pendingOnAccept = \_ -> return ()
        , pendingStream   = stream
        }


--------------------------------------------------------------------------------
-- | Run a client against the app on warp. The client is also given a way to
-- wait until warp's handler for its connection has finished.
withWarp :: Warp.Settings -> ServerApp -> (IO Bool -> ClientApp a) -> IO a
withWarp settings app client = do
    done <- newEmptyMVar
    let handlerDone = (== Just ()) <$> timeout (15 * 1000 * 1000) (takeMVar done)
    Warp.testWithApplicationSettings settings (return $ waiApp done app) $ \port ->
        runClient "127.0.0.1" port "/" (client handlerDone)


--------------------------------------------------------------------------------
-- | More than the socket buffers hold, so that sending it to a client that
-- isn't reading stalls.
huge :: BL.ByteString
huge = BL.replicate (64 * 1024 * 1024) 120


--------------------------------------------------------------------------------
-- | Kill a thread partway through sending a large message, then send a small
-- one. The client must only see whole messages.
testInterruptedSend :: Assertion
testInterruptedSend = do
    received <- withWarp Warp.defaultSettings server $ \_ conn ->
        let go acc = do
                msg <- receiveData conn
                if msg == "done" then return (reverse acc) else go (msg : acc)
        in go []
    assertBool "a message arrived damaged" (all (`elem` (big : afters)) received)
    afters @=? filter (/= big) received
  where
    afters = [BL8.pack ("after " ++ show i) | i <- [1 :: Int .. 20]]
    big    = BL.replicate (8 * 1024 * 1024) 120

    server pending = do
        conn <- acceptRequest pending
        forM_ afters $ \after -> do
            sender <- forkIO $ sendBinaryData conn big
            threadDelay 1000
            killThread sender
            sendBinaryData conn after
        sendBinaryData conn ("done" :: BL.ByteString)
        void (try (receiveDataMessage conn) :: IO (Either SomeException DataMessage))


--------------------------------------------------------------------------------
-- | The app gives up on a client that has stopped reading and returns. Warp's
-- handler finishes instead of waiting for the abandoned write, and the client
-- finds the connection closed partway through the message.
testAbandonStalledClient :: Assertion
testAbandonStalledClient = stalledClient Warp.defaultSettings $ \pending -> do
    conn   <- acceptRequest pending
    sender <- forkIO $ sendBinaryData conn huge
    threadDelay (100 * 1000)
    killThread sender


--------------------------------------------------------------------------------
-- | The app is still waiting on a send to a client that has stopped reading
-- when warp's timeout stops its handler. The write is on another thread, and
-- has to end too for the handler to finish.
testWarpTimeout :: Assertion
testWarpTimeout = stalledClient (Warp.setTimeout 1 Warp.defaultSettings) $
    \pending -> do
        conn <- acceptRequest pending
        sendBinaryData conn huge


--------------------------------------------------------------------------------
-- | A client that doesn't read until warp's handler has finished.
stalledClient :: Warp.Settings -> ServerApp -> Assertion
stalledClient settings server = do
    result <- withWarp settings server $ \handlerDone conn -> do
        finished <- handlerDone
        received <- try (receiveData conn)
        return (finished, received)
    case result of
        (False, _)        -> assertFailure "warp's handler never finished"
        (True, Right msg) -> assertFailure $
            "received all " ++ show (BL.length (msg :: BL.ByteString)) ++ " bytes"
        (True, Left (_ :: ConnectionException)) -> return ()
