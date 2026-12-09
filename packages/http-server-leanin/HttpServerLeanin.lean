/-
  The root module of the `http-server-leanin` package: it imports the context, server, and
  `Std.Http`-compatibility implementation modules, both the streaming `StdHandler` route and the
  buffered `Compat` route for stock `Std.Http.Server.Handler` values.
-/
import HttpServerLeanin.Context
import HttpServerLeanin.Server
import HttpServerLeanin.StdHandler
import HttpServerLeanin.Compat
