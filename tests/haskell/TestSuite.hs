--------------------------------------------------------------------------------
import qualified Network.WebSockets.Extensions.Tests
import qualified Network.WebSockets.Extensions.PermessageDeflate.Tests
import qualified Network.WebSockets.Handshake.Tests
import qualified Network.WebSockets.Http.Tests
import qualified Network.WebSockets.Hybi13.Demultiplex.Tests
import qualified Network.WebSockets.Interrupt.Tests
import qualified Network.WebSockets.Mask.Tests
import qualified Network.WebSockets.Server.Tests
import qualified Network.WebSockets.Tests
import qualified Network.WebSockets.Warp.Tests
import           System.Environment                          (getArgs)
import           Test.Framework                              (defaultMainWithArgs)


--------------------------------------------------------------------------------
-- | The runtime uses every core (-N in the cabal file), so threads within a
-- test race for real, but tests run one at a time (-j1), since the server
-- tests share ports.
main :: IO ()
main = do
    args <- getArgs
    defaultMainWithArgs tests ("-j1" : args)
  where
    tests =
        [ Network.WebSockets.Extensions.Tests.tests
        , Network.WebSockets.Extensions.PermessageDeflate.Tests.tests
        , Network.WebSockets.Handshake.Tests.tests
        , Network.WebSockets.Http.Tests.tests
        , Network.WebSockets.Hybi13.Demultiplex.Tests.tests
        , Network.WebSockets.Interrupt.Tests.tests
        , Network.WebSockets.Server.Tests.tests
        , Network.WebSockets.Mask.Tests.tests
        , Network.WebSockets.Tests.tests
        , Network.WebSockets.Warp.Tests.tests
        ]
