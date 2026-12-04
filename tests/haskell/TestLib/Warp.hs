--------------------------------------------------------------------------------
{-# LANGUAGE OverloadedStrings #-}
module TestLib.Warp
    ( withWarp
    , huge
    , stalledClient
    ) where


--------------------------------------------------------------------------------
import           Control.Concurrent.MVar       (MVar, newEmptyMVar, putMVar,
                                                takeMVar)
import           Control.Exception             (bracket, finally, try, tryJust)
import qualified Data.ByteString               as B
import qualified Data.ByteString.Lazy          as BL
import           Network.HTTP.Types            (status500)
import qualified Network.Wai                   as Wai
import qualified Network.Wai.Handler.Warp      as Warp
import           System.Timeout                (timeout)
import           Test.HUnit                    (Assertion, assertFailure)


--------------------------------------------------------------------------------
import           Network.WebSockets
import           Network.WebSockets.Connection (PendingConnection (..))
import qualified Network.WebSockets.Stream     as Stream


--------------------------------------------------------------------------------
-- | A websockets app on warp, wired up as @wai-websockets@ does, since that
-- package depends on this one. The 'MVar' is filled when warp's handler is done.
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
-- | Run a client against the app on warp, with a way to wait for the handler.
withWarp :: Warp.Settings -> ServerApp -> (IO Bool -> ClientApp a) -> IO a
withWarp settings app client = do
    done <- newEmptyMVar
    let handlerDone = (== Just ()) <$> timeout (15 * 1000 * 1000) (takeMVar done)
    Warp.testWithApplicationSettings settings (return $ waiApp done app) $ \port ->
        runClient "127.0.0.1" port "/" (client handlerDone)


--------------------------------------------------------------------------------
-- | More than the socket buffers hold, so a send to an idle client stalls.
huge :: BL.ByteString
huge = BL.replicate (64 * 1024 * 1024) 120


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
