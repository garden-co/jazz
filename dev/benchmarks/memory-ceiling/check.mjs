/**
 * `run.mjs --check`: instead of searching for a ceiling, each scenario is
 * measured once at the fixed size its adapter names, against the limits it
 * names there. Only a complete measurement under both limits passes.
 */

/** The most each side used in one step, in bytes. */
export function peaks({ ingest, cold }) {
  return {
    server: Math.max(
      0,
      ...ingest.chunks.map((chunk) => chunk.serverPeak),
      ingest.serverPeak ?? 0,
      ingest.probe?.serverPeak ?? 0,
      cold?.serverPeak ?? 0,
      cold?.serverHwm ?? 0,
    ),
    client: cold?.clientGrowth ?? 0,
  };
}

/**
 * Why a check fails: a limit crossed, an error (a timeout, a rejected edit, a
 * server that exited), or a size that wasn't fully measured. Empty: it passed.
 *
 * @param {{ size: number, server: number, client: number }} check limits in bytes
 * @param {{ scale: number, ingest: object, cold: object | null } | undefined} step
 * @param {string | null} error what kept the run from measuring, if anything
 */
export function checkProblems(check, step, error) {
  const problems = [];
  if (step) {
    const used = peaks(step);
    if (used.server > check.server) problems.push({ side: "server", used: used.server });
    if (used.client > check.client) problems.push({ side: "client", used: used.client });
  }
  if (error) problems.push({ error });
  else if (!step || step.scale !== check.size || !step.ingest.probe || !step.cold)
    problems.push({ error: `stopped at ${step?.scale ?? 0} of ${check.size}` });
  return problems;
}
