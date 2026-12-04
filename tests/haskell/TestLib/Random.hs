--------------------------------------------------------------------------------
module TestLib.Random
    ( seeded
    , newGen
    , draw
    ) where


--------------------------------------------------------------------------------
import           Control.Exception  (SomeException, catch)
import           Data.IORef         (IORef, atomicModifyIORef', newIORef)
import           Data.Tuple         (swap)
import           System.Environment (lookupEnv)
import           System.Random      (Random, StdGen, mkStdGen, randomIO,
                                     randomR)
import           Test.HUnit         (Assertion, assertFailure)


--------------------------------------------------------------------------------
-- | Run a test that makes random choices, naming its seed if it fails.
-- @WEBSOCKETS_TEST_SEED@ repeats the choices, but not the thread interleaving.
seeded :: (Int -> Assertion) -> Assertion
seeded test = do
    seed <- lookupEnv "WEBSOCKETS_TEST_SEED" >>= maybe randomIO (return . read)
    test seed `catch` \(e :: SomeException) -> assertFailure $
        "with WEBSOCKETS_TEST_SEED=" ++ show seed ++ ": " ++ show e


--------------------------------------------------------------------------------
-- | A source of random choices, one per thread, independent of scheduling.
newGen :: Int -> IO (IORef StdGen)
newGen = newIORef . mkStdGen


--------------------------------------------------------------------------------
draw :: Random a => IORef StdGen -> (a, a) -> IO a
draw gen range = atomicModifyIORef' gen (swap . randomR range)
