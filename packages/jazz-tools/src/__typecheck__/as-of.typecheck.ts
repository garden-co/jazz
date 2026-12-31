import type { AsOfRow, AsOfRows, Db, QueryBuilder, Transaction } from "../runtime/db.js";

declare const db: Db;
declare const tx: Transaction;
declare const notes: QueryBuilder<{ id: string; text: string }>;
declare const then: Date;

// A read of the past returns its rows and the time they were read as of.
async function reads(): Promise<void> {
  const past: AsOfRows<{ id: string; text: string }> = await db.allAsOf(notes, then);
  const one: AsOfRow<{ id: string; text: string }> = await db.oneAsOf(notes, 0, { branch: "main" });
  void [past.asOf.getTime(), one.row?.text];

  // It reads from the server: it takes no tier.
  // @ts-expect-error a tier on a read of the past
  await db.allAsOf(notes, then, { tier: "remote" });
  // asOf is not an option of reads of the present, subscriptions or transactions.
  // @ts-expect-error asOf on all
  await db.all(notes, { asOf: then });
  // @ts-expect-error asOf on a subscription
  db.subscribe(notes, () => undefined, { asOf: then });
  // @ts-expect-error asOf in a transaction
  await tx.all(notes, { asOf: then });
  // @ts-expect-error transactions don't read the past
  await tx.allAsOf(notes, then);
}
void reads;
