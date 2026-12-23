---
"jazz-tools": patch
---

A relay no longer stops serving everyone when one client's branch view needs a large value it hasn't fetched yet. Before, if a row on a draft branch arrived at the relay ahead of its base row's large-value chunks, the relay's tick failed partway through: clients later in that tick got nothing, and the rows written since the previous tick never reached them by their watches. Now only that row's masking waits for the chunks, and it goes out once they arrive; everyone else is served in the same tick. The same holds when a client opens a branch view over rows whose chunks haven't arrived. Any other failure while sending one client its updates now disconnects that client alone (it reconnects and resumes) instead of failing the whole tick.
