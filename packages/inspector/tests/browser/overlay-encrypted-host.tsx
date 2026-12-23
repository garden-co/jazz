// Browser-test fixture: a local-first page of an app with end-to-end encrypted
// columns, framing the overlay. The page itself reads its encrypted value; what
// the overlay may show of it is asserted in overlay-encrypted.spec.ts.
import { createRoot } from "react-dom/client";
import { useEffect, useRef, useState } from "react";
import { JazzProvider, useJazzClient, type JazzClientConfig } from "jazz-tools/react";
import { installInspectorHost } from "jazz-tools";
import { app } from "../../../jazz-tools/tests/fixtures/encrypted/jazz.generated.js";

const params = new URL(window.location.href).searchParams;
const SERVER_URL = params.get("serverUrl")!;
const SECRET = params.get("secret")!;

const config: JazzClientConfig = {
  env: "dev",
  serverUrl: SERVER_URL,
  initial: "device",
  client: () => import("jazz-tools/local-first"),
  localFirst: "now",
  encryption: { app },
  devMode: true,
};

function Host() {
  const { db } = useJazzClient();
  const [status, setStatus] = useState("Encrypting...");
  const iframe = useRef<HTMLIFrameElement>(null);
  useEffect(() => {
    let uninstall: (() => void) | undefined;
    void (async () => {
      await db.encryption.ready({ timeoutMs: 20_000 });
      const account = db.getConfig().accountId!;
      const id = crypto.randomUUID();
      const self = await db.encryption.members.row({ table: "projects", id }, account);
      await db
        .transaction((tx) => {
          tx.insert(app.projects, { name: "Plain project", ownerId: account }, { id });
          tx.insert(app.__e2ee_members, self);
        })
        .then((written) => written.wait({ tier: "global" }));
      await db.insert(app.tasks, { projectId: id, title: SECRET }).wait({ tier: "global" });
      await db.insert(app.notes, { text: "Plain note" }).wait({ tier: "global" });
      const tasks = await db.all(app.tasks.where({ projectId: id }));
      uninstall = installInspectorHost(db, iframe.current!.contentWindow!, window.location.origin);
      setStatus(`Host reads: ${tasks.map((task) => task.title).join()}`);
    })().catch((error) => setStatus(`Host failed: ${error?.stack ?? error}`));
    return () => uninstall?.();
  }, [db]);
  return (
    <>
      <p id="host-status">{status}</p>
      <iframe
        ref={iframe}
        title="jazz-inspector"
        src="/__jazz/embedded/embedded.html"
        style={{ width: 1100, height: 640 }}
      />
    </>
  );
}

createRoot(document.getElementById("root")!).render(
  <JazzProvider config={config} loading={<p id="host-status">Connecting...</p>}>
    <Host />
  </JazzProvider>,
);
