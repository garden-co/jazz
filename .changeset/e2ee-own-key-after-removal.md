---
"jazz-tools": patch
---

With encryption, a member who is removed from a space and added back can write in it again, even if they had made the space's key and reopened the app in between. The first encrypted write in a space no longer waits for keys the device made in other spaces and that the server hasn't confirmed yet; many of them could make it fail after 10 seconds.
