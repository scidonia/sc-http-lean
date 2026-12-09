/-
  The root module of the `http-server-leanin` package: it imports the context, upgrade, server,
  and `Std.Http`-compatibility implementation modules, both the streaming `StdHandler` route and
  the buffered `Compat` route for stock `Std.Http.Server.Handler` values.
-/
import HttpServerLeanin.Context
import HttpServerLeanin.Upgrade
import HttpServerLeanin.Server
import HttpServerLeanin.StdHandler
import HttpServerLeanin.Compat
