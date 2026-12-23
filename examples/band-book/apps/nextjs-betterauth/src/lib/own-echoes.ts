/**
 * The values a text field wrote that the synced value hasn't caught up with
 * yet, so the field can tell an echo of its own typing from someone else's
 * edit.
 *
 * On a thin client (BandBook's first seconds, before the local-first client
 * loads) a query shows a write only once the server has applied it, so while
 * someone types the synced value trails behind: "B", "Br", "Bri" arrive after
 * "Bridge" is already on screen. Taking those older values back as edits
 * would throw keystrokes away and base the next splice on stale text, which
 * scrambles it. On a local-first client the echo is immediate and the list
 * stays short.
 */
export type OwnEchoes = {
  /** Record a value this field just wrote. */
  wrote(value: string): void;
  /**
   * Whether a synced value is this field's own write coming back. If it is,
   * it and the older writes before it are forgotten. If it isn't, it is
   * someone else's edit (or a write that changed the value another way, such
   * as a "# " shortcut): every pending write is forgotten, and the caller
   * should show the value.
   */
  isOwnEcho(value: string): boolean;
};

export function ownEchoes(): OwnEchoes {
  let pending: string[] = [];
  return {
    wrote(value) {
      pending.push(value);
    },
    isOwnEcho(value) {
      const index = pending.indexOf(value);
      if (index === -1) {
        pending = [];
        return false;
      }
      pending = pending.slice(index + 1);
      return true;
    },
  };
}
