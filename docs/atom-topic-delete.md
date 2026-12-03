# Opt-in Atom topic Delete

The pinned administration clients send the same `DELETE /name?api-version=…`
request for topics and queues. The explicitly installed singleton Delete
handler authorizes the canonical resource, captures one live binding, and
dispatches on that binding's actual kind. A stale binding is refused; the
handler does not look up another entity by name. An outer subscription Delete
handler can delegate singleton requests to it.

The local retirement owner, rather than the HTTPS handler, owns cleanup:

- **200, empty body:** This generation was atomically hidden. No purge or
  cleanup-completion promise is made.
- **409:** A separately retiring subscription still has cleanup pending.
  The topic is live, and its remaining children are untouched.
  A later request can try again after the owner makes progress.
- **404:** There is no matching live binding, or the retained binding went
  stale before the owner applied the request.

The owner advances bounded pages and resumes persisted jobs on reopen.
Ordinary startup and the replicated owner do not activate Atom Delete.
The isolated `topic-delete` fixture takes the approved SDK launch arguments
from `SWITCHYARD_ATOM_TOPIC_DELETE_SDK_ARGS`, in the
[queue fixture format](atom-queue-definitions.md). It checks the exception and
counts the requests with the default SDK retry policy; the server does not promise
automatic retries.
