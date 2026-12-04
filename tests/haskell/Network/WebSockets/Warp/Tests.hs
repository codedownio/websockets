--------------------------------------------------------------------------------
-- | Interrupted and abandoned sends over warp.
{-# LANGUAGE OverloadedStrings #-}
module Network.WebSockets.Warp.Tests
    ( tests
    ) where


--------------------------------------------------------------------------------
import           Control.Concurrent             (forkIO, killThread,
                                                 threadDelay)
import           Control.Exception              (SomeException, try)
import           Control.Monad                  (forM_, void)
import qualified Data.ByteString.Lazy           as BL
import qualified Data.ByteString.Lazy.Char8     as BL8
import qualified Network.Wai.Handler.Warp       as Warp
import           Test.Framework                 (Test, testGroup)
import           Test.Framework.Providers.HUnit (testCase)
import           Test.HUnit                     (Assertion, assertBool, (@=?))


--------------------------------------------------------------------------------
import           Network.WebSockets
import           TestLib.Warp


--------------------------------------------------------------------------------
tests :: Test
tests = testGroup "Network.WebSockets.Warp.Tests"
    [ testCase "interrupted send"                  testInterruptedSend
    , testCase "abandon a stalled client"          testAbandonStalledClient
    , testCase "warp times out a stalled send"     testWarpTimeout
    ]


--------------------------------------------------------------------------------
-- | Kill a sender partway through a large message: the client sees only whole
-- messages.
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
-- | The app abandons a client that has stopped reading, and warp's handler
-- finishes without waiting for the write.
testAbandonStalledClient :: Assertion
testAbandonStalledClient = stalledClient Warp.defaultSettings $ \pending -> do
    conn   <- acceptRequest pending
    sender <- forkIO $ sendBinaryData conn huge
    threadDelay (100 * 1000)
    killThread sender


--------------------------------------------------------------------------------
-- | Warp's timeout stops a handler stuck sending to a client that won't read.
testWarpTimeout :: Assertion
testWarpTimeout = stalledClient (Warp.setTimeout 1 Warp.defaultSettings) $
    \pending -> do
        conn <- acceptRequest pending
        sendBinaryData conn huge


