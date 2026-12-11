import { ReadTier, type Db } from "jazz-tools";
import { app } from "../jazz.generated.js";

// #region reading-tier-solid
export function subscribeTodosAtGlobal(db: Db, onCount: (count: number) => void) {
  return db.subscribe(app.todos.where({ done: false }), (todos) => onCount(todos.length), {
    tier: ReadTier.Remote,
  });
}
// #endregion reading-tier-solid
