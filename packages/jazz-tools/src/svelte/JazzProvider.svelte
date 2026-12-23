<script lang="ts">
  import { onMount, tick, untrack, type Snippet } from "svelte";
  import { writable } from "svelte/store";
  import { openBrowserSessionCore, type JazzClientConfig } from "../session/create-jazz-session.js";
  import {
    attachJazzSessionConsumer,
    jazzSessionErrorViewProps,
    ownJazzSession,
    startJazzSession,
    type JazzSession,
    type JazzSessionErrorViewProps,
  } from "../session/jazz-session.js";
  import type { JazzClient } from "./create-jazz-client.js";
  import JazzSvelteClientProvider from "./JazzSvelteClientProvider.svelte";
  import { setJazzSession } from "./session-state.js";
  import { refuseAutoAttachDevTools, type NoAutoAttachDevTools } from "../runtime/removed-provider-props.js";
  import { assertNoClassicProviderProps } from "../classic-api.js";

  type Props = NoAutoAttachDevTools & {
    children: Snippet;
    signedOut?: Snippet;
    loading?: Snippet;
    /** Shown when there is no usable client (`status: "error"`), with `{ error, recovery, retry }`. */
    error?: Snippet<[JazzSessionErrorViewProps]>;
    /** Shown once the session is closed (`session.close()`): nothing by default. */
    closed?: Snippet;
  } & (
      | { config: JazzClientConfig; session?: never }
      | { session: JazzSession<JazzClient>; config?: never }
    );
  let { children: renderChildren, signedOut, loading, error, closed, config, session: external, ...rest }: Props = $props();
  // Re-checked whenever the props change: Classic configuration arriving
  // later is refused too.
  $effect.pre(() => {
    refuseAutoAttachDevTools("JazzProvider", rest);
    assertNoClassicProviderProps("JazzProvider", rest);
  });
  untrack(() => {
    refuseAutoAttachDevTools("JazzProvider", rest);
    assertNoClassicProviderProps("JazzProvider", rest);
  });
  // One provider, one session: key the provider to replace its configuration.
  const owned = untrack(() => !external);
  const session = untrack(() => {
    if (!config === !external)
      throw new Error(
        "<JazzProvider> takes either `config` (its session's configuration, e.g. config={{ serverUrl: \"/jazz\" }}) or a `session` from createJazzClient.",
      );
    if (config && "account" in config)
      throw new Error(
        "<JazzProvider config> is the session's configuration and takes no `account`: the session signs in itself (createDeviceAccount(), or your backend's user). For a client you opened yourself, use <JazzSvelteClientProvider client>.",
      );
    return external ?? ownJazzSession({ ...config! }, openBrowserSessionCore, { start: false });
  });
  setJazzSession(session);
  const snapshotStore = writable(session.getSnapshot());
  // The client as its own signal, changing only when the session's client
  // does. Passing `$snapshotStore.client` straight on would re-read the whole
  // store: every new snapshot with the same client (the in-place
  // local-first upgrade publishes one) would re-run the client provider,
  // which clears its context and remounts the app, dropping component state
  // such as a half-typed form (#5459).
  const client = $derived(
    $snapshotStore.status === "ready" ? $snapshotStore.client : undefined,
  );
  const errorView = $derived(
    $snapshotStore.status === "error" ? jazzSessionErrorViewProps(session, $snapshotStore) : undefined,
  );
  onMount(() => {
    const lease = attachJazzSessionConsumer(session);
    const update = () => {
      const observed = session.getSnapshot();
      snapshotStore.set(observed);
      if (observed.status !== "ready") void tick().then(() => lease.acknowledge(observed));
    };
    const unsubscribe = session.subscribe(update);
    update();
    if (owned) void startJazzSession(session as JazzSession<unknown>).catch(() => {});
    return () => {
      unsubscribe();
      lease.release();
      if (owned) void session.close().catch(console.error);
    };
  });
</script>

{#snippet pending()}
  {#if errorView}
    {#if error}{@render error(errorView)}{:else}
      <p role="alert">{errorView.error.message}</p>
      <button onclick={() => void errorView.retry()}>Retry</button>
    {/if}
  {:else if $snapshotStore.status === "signed-out" || $snapshotStore.status === "signing-out"}
    {@render signedOut?.()}
  {:else if $snapshotStore.status === "closed"}
    {@render closed?.()}
  {:else if loading}
    {@render loading()}
  {:else}
    <p role="status">Loading...</p>
  {/if}
{/snippet}
{#if client}
  {#key client}
    <JazzSvelteClientProvider {client} inSession>
      {#snippet children()}{@render renderChildren()}{/snippet}
      {#snippet fallback()}{@render pending()}{/snippet}
    </JazzSvelteClientProvider>
  {/key}
{:else}
  {@render pending()}
{/if}
