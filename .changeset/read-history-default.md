---
"jazz-tools": minor
---

**Breaking:** history is narrower by default. A table without `readHistory` now shows a past version (`$history`) only to a reader who can read the row now and could read it while that version was current: `allOf(hasCurrentAccess(), hasHistoricalAccess())`. Before, anyone who could read the row now saw all of its history, including versions written before they had access. Large values of past versions already followed this rule, so rows and their chunks now agree. Reads as of a past snapshot or position, and reads through a frozen branch base, follow the same rule for versions a later write has superseded. To keep the old behaviour for a table, set `readHistory: hasCurrentAccess()`. See "Upgrading from beta.9" in Backups and Upgrades.
