import { useMemo } from "react";
import { JazzProvider, useJazzSession } from "jazz-tools/nitro-ui";
import { TapGestureRecognizer, Text, View, useSafeAreaInsets } from "nitro-ui-renderer";
import { serverUrl } from "./server-url";
import { TodoList } from "./TodoList";

function SessionFallback() {
  const { error, retry } = useJazzSession();
  const retryTap = useMemo(() => {
    const tap = new TapGestureRecognizer();
    tap.onTap = () => void retry().catch(() => {});
    return tap;
  }, [retry]);
  return (
    <View layout={{ flex: 1, justifyContent: "center", alignItems: "center", padding: 24 }}>
      {error ? (
        <>
          <Text color={0x991b1bff} textAlign="center">
            {error.message}
          </Text>
          <Text
            color={0xffffffff}
            fontWeight="semibold"
            layout={{ marginTop: 12, paddingVertical: 10, paddingHorizontal: 16 }}
            style={{ background: 0x111827ff, cornerRadius: 6 }}
            gestureRecognizers={[retryTap]}
          >
            Try again
          </Text>
        </>
      ) : (
        <Text color={0x374151ff}>Loading secure credentials and Jazz runtime...</Text>
      )}
    </View>
  );
}

export function App() {
  const insets = useSafeAreaInsets();
  return (
    <JazzProvider
      config={{ serverUrl, env: "dev", initial: "device" }}
      loading={<SessionFallback />}
      error={<SessionFallback />}
    >
      <View
        layout={{ flex: 1, paddingTop: insets.top + 20, paddingHorizontal: 16 }}
        style={{ background: 0xf4f4f4ff }}
      >
        <Text fontSize={28} fontWeight="bold" color={0x111827ff}>
          Todos
        </Text>
        <TodoList />
      </View>
    </JazzProvider>
  );
}
