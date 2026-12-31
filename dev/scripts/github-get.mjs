/**
 * GET from GitHub's REST API for the release scripts. A dropped connection, a
 * timeout, a rate limit or a server error says nothing about the release, so
 * those are tried again, and logged. Any other answer fails at once.
 */
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export async function githubGet(
  path,
  {
    repo = process.env.REPO,
    token = process.env.GH_TOKEN,
    attempts = 5,
    fetchImpl = fetch,
    sleep = wait,
    log = console.log,
  } = {},
) {
  for (let attempt = 1; ; attempt++) {
    let problem;
    try {
      const response = await fetchImpl(`https://api.github.com/repos/${repo}/${path}`, {
        signal: AbortSignal.timeout(30_000),
        headers: {
          accept: "application/vnd.github+json",
          authorization: `Bearer ${token}`,
          "x-github-api-version": "2022-11-28",
        },
      });
      if (response.ok) return await response.json();
      problem = new Error(`GET ${path} failed: ${response.status}`);
      if (response.status !== 429 && response.status < 500) problem.final = true;
    } catch (error) {
      problem = new Error(`GET ${path} failed: ${error.cause?.message ?? error.message}`, {
        cause: error,
      });
    }
    if (problem.final || attempt >= attempts) throw problem;
    const delayMs = 2_000 * 2 ** (attempt - 1);
    log(
      `${problem.message}; attempt ${attempt} of ${attempts}, trying again in ${delayMs / 1000} s`,
    );
    await sleep(delayMs);
  }
}
