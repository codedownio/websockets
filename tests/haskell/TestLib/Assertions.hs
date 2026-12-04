--------------------------------------------------------------------------------
module TestLib.Assertions
    ( within
    , assertKilled
    , assertClosed
    , shouldBeMessages
    ) where


--------------------------------------------------------------------------------
import           Control.Exception    (AsyncException (..), SomeException,
                                       fromException)
import qualified Data.ByteString.Lazy as BL
import           System.Timeout       (timeout)
import           Test.HUnit           (Assertion, assertFailure, (@=?))


--------------------------------------------------------------------------------
import           Network.WebSockets


--------------------------------------------------------------------------------
-- | Fail rather than hang when something that should be quick isn't.
within :: String -> IO a -> IO a
within what io = timeout 5000000 io >>=
    maybe (assertFailure $ "timed out: " ++ what) return


--------------------------------------------------------------------------------
assertKilled :: Either SomeException () -> Assertion
assertKilled (Left e) | Just ThreadKilled <- fromException e = return ()
assertKilled r = assertFailure $ "expected ThreadKilled, got " ++ show r


--------------------------------------------------------------------------------
assertClosed :: Either SomeException () -> Assertion
assertClosed (Left e) | Just ConnectionClosed <- fromException e = return ()
assertClosed r = assertFailure $ "expected ConnectionClosed, got " ++ show r


--------------------------------------------------------------------------------
-- | Compare messages without printing kilobytes of payload when they differ.
shouldBeMessages :: [BL.ByteString] -> [BL.ByteString] -> Assertion
shouldBeMessages expected received = map describe expected @=? map describe received
  where
    describe bs
        | BL.length bs <= 16 = show bs
        | otherwise          = show (BL.length bs) ++ " bytes, sum " ++
            show (BL.foldl' (\acc w -> acc + fromIntegral w) (0 :: Int) bs)
