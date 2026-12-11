import { Data, Effect, Option } from "effect";
import { isNoJazzAccountError } from "jazz-tools/backend";
import { Jazz } from "jazz-tools/effect";
import { app } from "../jazz.generated";
import { addChecklist } from "../src/model";
import { jazz, jazzClient } from "./jazz";

class RouteError extends Data.TaggedError("RouteError")<{
  status: 401 | 404 | 409;
  message: string;
}> {}

/**
 * POST /api/shows/:id/checklist: add the standard pre-show checklist. The
 * route acts as the requesting user (`client.forUser`), so permissions.ts decides
 * whether they may add tasks to this show, exactly as for the browser.
 */
export function checklistRoute(request: Request, showId: string): Promise<Response> {
  const program = Effect.gen(function* () {
    // Null when signed out, or signed in without a Jazz account yet.
    const session = yield* Effect.promise(async () =>
      (await jazz()).sessionFor(request).catch((error: unknown) => {
        if (isNoJazzAccountError(error)) return null;
        throw error;
      }),
    );
    if (!session) return yield* new RouteError({ status: 401, message: "sign in required" });
    const { account } = session;
    const client = yield* Effect.promise(() => jazzClient());
    const db = Jazz.fromDb(yield* Effect.promise(() => client.forUser(session)));

    const profile = yield* db.one(app.crew.where({ account }), { tier: "remote" });
    if (Option.isNone(profile))
      return yield* new RouteError({ status: 409, message: "set up your crew profile first" });
    const show = yield* db.one(app.shows.where({ id: showId }), { tier: "remote" });
    if (Option.isNone(show))
      return yield* new RouteError({ status: 404, message: "show not found" });
    const existing = yield* db.all(app.tasks.where({ showId }), { tier: "remote" });

    const added = yield* addChecklist(db, { account, profile: profile.value }, showId, existing);
    return Response.json({ added: added.map((task) => task.title) });
  });
  return Effect.runPromise(
    program.pipe(
      Effect.catchTag("RouteError", (error) =>
        Effect.succeed(Response.json({ error: error.message }, { status: error.status })),
      ),
      Effect.catchTag("JazzWriteRejected", (error) =>
        Effect.succeed(Response.json({ error: error.message }, { status: 403 })),
      ),
    ),
  );
}
