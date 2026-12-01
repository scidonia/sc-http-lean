/-!
# `Http`

The root module of the HTTP package. It defines no values yet: the request, response and stream
values arrive with the values work, and the wire codecs, the exchange engine and the policy
decisions arrive after them.

This module imports nothing, so a consumer that needs only the HTTP types takes no wire codec,
engine, policy, or runtime adapter with them.
-/
