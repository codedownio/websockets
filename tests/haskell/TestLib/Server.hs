--------------------------------------------------------------------------------
{-# LANGUAGE OverloadedStrings #-}
module TestLib.Server
    ( waitSome
    , interruptedSend
    ) where


--------------------------------------------------------------------------------
import           Control.Concurrent         (forkIO, killThread, threadDelay)
import           Control.Concurrent.Async   (async, cancel)
import           Control.Exception          (SomeException, catch)
import           Control.Monad              (forM_)
import qualified Data.ByteString.Lazy       as BL
import qualified Data.ByteString.Lazy.Char8 as BL8
import           Test.HUnit                 (Assertion, (@=?))


--------------------------------------------------------------------------------
import           Network.WebSockets


--------------------------------------------------------------------------------
waitSome :: IO ()
waitSome = threadDelay $ 200 * 1000


--------------------------------------------------------------------------------
-- | Serve on the port, killing a sender partway through each of several large
-- messages and following each with a small one: the client sees only whole
-- messages.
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
    -- Incompressible, so it's large on the wire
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
