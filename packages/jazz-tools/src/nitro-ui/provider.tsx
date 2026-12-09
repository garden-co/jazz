import { useMemo } from "react";
import { TapGestureRecognizer, Text, View } from "nitro-ui-renderer";
import type { PublicSession } from "../runtime/context.js";
import type { Db } from "../runtime/db.js";
import { useDb as useCoreDb, useJazzClient as useCoreJazzClient } from "../react-core/provider.js";
import {
  JazzSessionProvider,
  type JazzSessionSourceProps,
  type JazzSessionViewProps,
} from "../react-core/session.js";
import { refuseRemovedProviderProps } from "../react/provider-props.js";
import { assertNoClassicProviderProps } from "../classic-api.js";
import { openNativeSessionCore, type JazzClientConfig } from "./create-jazz-session.js";
import type { JazzClient } from "./create-jazz-client.js";

export { JazzClientProvider, type JazzClientProviderProps } from "../react-core/provider.js";

interface JazzClientContextValue {
  db: Db;
  session: PublicSession | null;
  shutdown: JazzClient["shutdown"];
}

export type JazzProviderProps = JazzSessionSourceProps<JazzClientConfig, JazzClient> &
  JazzSessionViewProps<JazzClient>;

/**
 * Jazz for a NitroUI app: owns a session (`config`) or shows yours
 * (`session`), renders `children` with its client once someone is signed in,
 * and `signedOut`, `loading` or `error` otherwise. Read the session anywhere
 * below with `useJazzSession()`.
 */
export function JazzProvider(props: JazzProviderProps) {
  assertNoClassicProviderProps("JazzProvider", props);
  refuseRemovedProviderProps(props);
  const { loading, error, ...rest } = props;
  return (
    <JazzSessionProvider
      {...rest}
      openCore={openNativeSessionCore}
      loading={
        loading === undefined ? (
          <View layout={{ padding: 24 }}>
            <Text>Loading…</Text>
          </View>
        ) : (
          loading
        )
      }
      error={error === undefined ? ({ retry }) => <DefaultError retry={retry} /> : error}
    />
  );
}

function DefaultError({ retry }: { retry: () => Promise<void> | void }) {
  const tap = useMemo(() => {
    const recognizer = new TapGestureRecognizer();
    recognizer.onTap = () => void retry();
    return recognizer;
  }, [retry]);
  return (
    <View layout={{ padding: 24 }}>
      <Text>Jazz couldn’t start. Please try again.</Text>
      <Text layout={{ paddingVertical: 12 }} gestureRecognizers={[tap]}>
        Try again
      </Text>
    </View>
  );
}

export function useJazzClient(): JazzClientContextValue {
  return useCoreJazzClient() as JazzClientContextValue;
}

export function useDb(): Db {
  return useCoreDb<Db>();
}

export type { JazzClientContextValue };
