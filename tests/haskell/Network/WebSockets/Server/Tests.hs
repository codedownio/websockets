--------------------------------------------------------------------------------
{-# LANGUAGE OverloadedStrings   #-}
{-# LANGUAGE ScopedTypeVariables #-}
module Network.WebSockets.Server.Tests
    ( tests
    ) where


--------------------------------------------------------------------------------
import           Control.Applicative            ((<|>))
import           Control.Concurrent             (forkIO, killThread,
                                                 threadDelay)
import           Control.Concurrent.Async       (Async, async, cancel)
import           Control.Exception              (SomeException, catch, handle,
                                                 try)
import           Control.Monad                  (forM_, forever, replicateM, unless)
import           Data.IORef                     (IORef, newIORef, readIORef,
                                                 writeIORef)

--------------------------------------------------------------------------------
import qualified Data.ByteString.Lazy           as BL
import qualified Data.ByteString.Lazy.Char8     as BL8
import           Data.Text                      (Text)
import           System.Environment             (getEnvironment)
import           System.Timeout                 (timeout)
import           Test.Framework                 (Test, testGroup)
import           Test.Framework.Providers.HUnit (testCase)
import           Test.HUnit                     (Assertion, assert,
                                                 assertFailure, (@=?))
import           Test.QuickCheck                (Arbitrary, arbitrary)
import           Test.QuickCheck.Gen            (Gen (..))
import           Test.QuickCheck.Random         (newQCGen)


--------------------------------------------------------------------------------
import           Network.WebSockets
import           Network.WebSockets.Tests.Util


--------------------------------------------------------------------------------
tests :: Test
tests = testGroup "Network.WebSockets.Server.Tests"
    [ testCase "simple server/client" testSimpleServerClient
    , testCase "bulk server/client"   testBulkServerClient
    , testCase "onPong"               testOnPong
    , testCase "ipv6 server"          testIpv6Server
    , testCase "reject request"       testRejectRequest
    , testCase "interrupted send"     testInterruptedSend
    , testCase "interrupted send, compressed" testInterruptedSendCompressed
    , testCase "abandon a stalled client"     testAbandonStalledClient
    , testCase "interrupted receive"  testInterruptedReceive
    ]


--------------------------------------------------------------------------------
testSimpleServerClient :: Assertion
testSimpleServerClient = testServerClient "127.0.0.1" $ \conn -> mapM_ (sendTextData conn)


--------------------------------------------------------------------------------
-- | This is a bit ugly but it seems CI services don't support ipv6 in 2018.
skipIpv6Incompatible :: Assertion -> Assertion
skipIpv6Incompatible assertion = do
    env <- getEnvironment
    case lookup "TRAVIS" env <|> lookup "CIRCLECI" env of
        Just "true" -> return ()
        _           -> assertion

--------------------------------------------------------------------------------
testIpv6Server :: Assertion
testIpv6Server = skipIpv6Incompatible $
    testServerClient "::1" $ \conn -> mapM_ (sendTextData conn)

--------------------------------------------------------------------------------
testBulkServerClient :: Assertion
testBulkServerClient = testServerClient "127.0.0.1" sendTextDatas

--------------------------------------------------------------------------------
testServerClient :: String -> (Connection -> [BL.ByteString] -> IO ()) -> Assertion
testServerClient host sendMessages = withEchoServer host 42940 "Bye" $ do
    texts  <- map unArbitraryUtf8 <$> sample
    texts' <- runClient host 42940 "/chat" $ client texts
    texts @=? texts'
  where
    client :: [BL.ByteString] -> ClientApp [BL.ByteString]
    client texts conn = do
        sendMessages conn texts
        texts' <- replicateM (length texts) (receiveData conn)
        sendClose conn ("Bye" :: BL.ByteString)
        expectCloseException conn "Bye"
        return texts'

--------------------------------------------------------------------------------
testRejectRequest :: Assertion
testRejectRequest = withRejectingServer
  where
    client :: ClientApp ()
    client _ = error "Client should not be able to connect"

    server :: ServerApp
    server pendingConnection = rejectRequest pendingConnection "Bye"

    withRejectingServer :: IO ()
    withRejectingServer = do
        serverThread <- async $ runServer "127.0.0.1" 42940 server
        waitSome
        () <- runClient "127.0.0.1" 42940 "/chat" client `catch` handler
        waitSome
        cancel serverThread
        return ()

    handler :: HandshakeException -> IO ()
    handler (RequestRejected _ response) = do
        responseCode response @=? 400
    handler exc  = error $ "Unexpected exception " ++ show exc

--------------------------------------------------------------------------------
testOnPong :: Assertion
testOnPong = withEchoServer "127.0.0.1" 42941 "Bye" $ do
    gotPong <- newIORef False
    let opts = defaultConnectionOptions
                   { connectionOnPong = \_ -> writeIORef gotPong True
                   }

    rcv <- runClientWith "127.0.0.1" 42941 "/" opts [] client
    assert rcv
    assert =<< readIORef gotPong
  where
    client :: ClientApp Bool
    client conn = do
        sendPing conn ("What's a fish without an eye?" :: Text)
        sendTextData conn ("A fsh!" :: Text)
        msg <- receiveData conn
        sendCloseCode conn 1000 ("Bye" :: BL.ByteString)
        expectCloseException conn "Bye"
        return $ "A fsh!" == (msg :: Text)


--------------------------------------------------------------------------------
sample :: Arbitrary a => IO [a]
sample = do
    gen <- newQCGen
    return $ (unGen arbitrary) gen 512


--------------------------------------------------------------------------------
waitSome :: IO ()
waitSome = threadDelay $ 200 * 1000

--------------------------------------------------------------------------------
withEchoServer :: String -> Int -> BL.ByteString -> IO a -> IO a
withEchoServer host port expectedClose action = do
    cRef <- newIORef False
    serverThread <- async $ runServer host port (\c -> server c `catch` handleClose cRef)
    waitSome
    result <- action
    waitSome
    cancel serverThread
    closeCalled <- readIORef cRef
    unless closeCalled $ error "Expecting the CloseRequest exception"
    return result
  where
    server :: ServerApp
    server pc = do
        conn <- acceptRequest pc
        forever $ do
            msg <- receiveDataMessage conn
            sendDataMessage conn msg

    handleClose :: IORef Bool -> ConnectionException -> IO ()
    handleClose cRef (CloseRequest i msg) = do
        i @=? 1000
        msg @=? expectedClose
        writeIORef cRef True
    handleClose _ ConnectionClosed =
        error "Unexpected connection closed exception"
    handleClose _ (ParseException _) =
        error "Unexpected parse exception"
    handleClose _ (UnicodeException _) =
        error "Unexpected unicode exception"


--------------------------------------------------------------------------------
expectCloseException :: Connection -> BL.ByteString -> IO ()
expectCloseException conn msg = act `catch` handler
    where
        act = receiveDataMessage conn >> error "Expecting CloseRequest exception"
        handler (CloseRequest i msg') = do
            i @=? 1000
            msg' @=? msg
        handler ConnectionClosed = error "Unexpected connection closed"
        handler (ParseException _) = error "Unexpected parse exception"
        handler (UnicodeException _) = error "Unexpected unicode exception"


--------------------------------------------------------------------------------
-- | Kill a thread partway through sending a large message, then send a small
-- one. The client must only see whole messages: a frame cut short would make
-- it read the next frame's header as payload.
testInterruptedSend :: Assertion
testInterruptedSend = interruptedSend 42942 defaultConnectionOptions


--------------------------------------------------------------------------------
-- | The same with compression, where each message is compressed against the
-- ones before it: a message compressed but never sent would leave the client
-- unable to read any later one.
testInterruptedSendCompressed :: Assertion
testInterruptedSendCompressed = interruptedSend 42944 defaultConnectionOptions
    { connectionCompressionOptions =
        PermessageDeflateCompression defaultPermessageDeflate
    }


--------------------------------------------------------------------------------
interruptedSend :: Int -> ConnectionOptions -> Assertion
interruptedSend port opts = do
    serverThread <- async $ runServerWithOptions serverOpts server
    waitSome
    received <- runClientWith "127.0.0.1" port "/" opts [] client
    cancel serverThread
    all (`elem` (big : afters)) received @=? True
    afters @=? filter (/= big) received
  where
    serverOpts = defaultServerOptions
        { serverHost              = "127.0.0.1"
        , serverPort              = port
        , serverConnectionOptions = opts
        }

    rounds = 20 :: Int
    afters = [BL8.pack ("after " ++ show i) | i <- [1 .. rounds]]
    -- Doesn't compress, so that it is large on the wire either way
    big = BL.pack $ take (2 * 1024 * 1024) $
        map (fromIntegral . (`div` 65536)) $
        iterate (\x -> (x * 1103515245 + 12345) `mod` 2147483648) (1 :: Int)

    server :: ServerApp
    server pending = do
        conn <- acceptRequest pending
        forM_ afters $ \after -> do
            sender <- forkIO $ sendBinaryData conn big
            threadDelay 1000
            killThread sender
            sendBinaryData conn after
        sendBinaryData conn ("done" :: BL.ByteString)
        _ <- receiveDataMessage conn `catch` \(_ :: SomeException) -> return (Text "" Nothing)
        return ()

    client :: ClientApp [BL.ByteString]
    client conn = go []
      where
        go acc = do
            msg <- receiveData conn
            if msg == "done"
                then return (reverse acc)
                else go (msg : acc)


--------------------------------------------------------------------------------
-- | The server gives up on a client that has stopped reading and its app
-- returns. The connection must then be closed, rather than cleanup waiting for
-- the abandoned write: the client finds the connection closed partway through
-- the message, instead of receiving all of it or waiting forever.
testAbandonStalledClient :: Assertion
testAbandonStalledClient = do
    serverThread <- async $ runServer "127.0.0.1" 42945 server
    waitSome
    result <- timeout (20 * 1000 * 1000) $ runClient "127.0.0.1" 42945 "/" client
    cancel serverThread
    case result of
        Just (Left _)    -> return ()
        Just (Right msg) -> assertFailure $
            "received all " ++ show (BL.length msg) ++ " bytes"
        Nothing          -> assertFailure "the connection was never closed"
  where
    -- More than the socket buffers hold, so the write stalls
    big = BL.replicate (64 * 1024 * 1024) 120

    server :: ServerApp
    server pending = do
        conn <- acceptRequest pending
        sender <- forkIO $ sendBinaryData conn big
        threadDelay (100 * 1000)
        killThread sender

    client :: ClientApp (Either ConnectionException BL.ByteString)
    client conn = do
        threadDelay (500 * 1000)
        try (receiveData conn)


--------------------------------------------------------------------------------
-- | Interrupt receives partway through large messages, then go on receiving.
-- Every message must arrive whole: an interrupted receive that dropped what it
-- had read would leave the next one reading payload as a frame header.
testInterruptedReceive :: Assertion
testInterruptedReceive = do
    serverThread <- async $ runServer "127.0.0.1" 42943 server
    waitSome
    received <- runClient "127.0.0.1" 42943 "/" client
    cancel serverThread
    all (== big) received @=? True
  where
    rounds = 40 :: Int
    -- Read as a frame header, a payload byte gives an unknown opcode
    big = BL.replicate (4 * 1024 * 1024) 0x8c

    server :: ServerApp
    server pending = do
        conn <- acceptRequest pending
        forM_ [1 .. rounds] $ \_ -> sendBinaryData conn big
        sendBinaryData conn ("done" :: BL.ByteString)
        _ <- receiveDataMessage conn `catch` \(_ :: SomeException) -> return (Text "" Nothing)
        return ()

    client :: ClientApp [BL.ByteString]
    client conn = go []
      where
        go acc = do
            interrupted <- timeout 1000 (receiveData conn)
            case interrupted of
                Just "done" -> return (reverse acc)
                Just msg    -> next (msg : acc)
                Nothing     -> next acc
        next acc = do
            msg <- receiveData conn
            if msg == "done"
                then return (reverse acc)
                else go (msg : acc)
