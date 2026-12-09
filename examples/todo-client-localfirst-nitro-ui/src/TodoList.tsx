import { useMemo, useRef, useState } from "react";
import {
  ScrollView,
  ScrollViewContent,
  TapGestureRecognizer,
  Text,
  TextInput,
  View,
  type TextInputRef,
} from "nitro-ui-renderer";
import { useAll, useJazzSession } from "jazz-tools/nitro-ui";
import { app, type Todo } from "../jazz.generated";

// NitroUI has no Pressable: a tap recognizer on a native view is its button.
function useTap(onTap: () => void) {
  const latest = useRef(onTap);
  latest.current = onTap;
  return useMemo(() => {
    const tap = new TapGestureRecognizer();
    tap.onTap = () => latest.current();
    return [tap];
  }, []);
}

function Button({ label, color, onTap }: { label: string; color: number; onTap: () => void }) {
  return (
    <Text
      color={color}
      fontWeight="semibold"
      layout={{ paddingVertical: 10, paddingHorizontal: 12 }}
      gestureRecognizers={useTap(onTap)}
    >
      {label}
    </Text>
  );
}

function TodoRow({
  todo,
  onToggle,
  onDelete,
}: {
  todo: Todo;
  onToggle: () => void;
  onDelete: () => void;
}) {
  return (
    <View
      layout={{ flexDirection: "row", alignItems: "center", marginBottom: 8, paddingLeft: 12 }}
      style={{ background: 0xffffffff, cornerRadius: 10 }}
    >
      <Text
        layout={{ flex: 1, paddingVertical: 12 }}
        color={todo.done ? 0x6b7280ff : 0x111827ff}
        gestureRecognizers={useTap(onToggle)}
      >
        {`${todo.done ? "☑" : "☐"}  ${todo.title.trim() || "Untitled todo"}`}
      </Text>
      <Button label="Delete" color={0xb91c1cff} onTap={onDelete} />
    </View>
  );
}

export function TodoList() {
  const input = useRef<TextInputRef>(null);
  const [title, setTitle] = useState("");
  const [showDoneOnly, setShowDoneOnly] = useState(false);
  const [errorMessage, setErrorMessage] = useState<string | null>(null);

  const { data: todos = [], db } = useAll(
    showDoneOnly ? app.todos.where({ done: true }) : app.todos.where({}),
  );
  const session = useJazzSession();
  const sessionUserId = session.user?.accountId ?? null;

  const addTodo = () => {
    const trimmed = title.trim();
    if (!trimmed || !sessionUserId) return;
    db.insert(app.todos, { title: trimmed, done: false, owner_id: sessionUserId });
    // Programmatic edits bypass onTextChanged, so reset the state too.
    input.current?.setText("");
    setTitle("");
    setErrorMessage(null);
  };

  const attempt = (action: () => void, denied: string) => {
    try {
      action();
      setErrorMessage(null);
    } catch {
      setErrorMessage(denied);
    }
  };

  return (
    <View layout={{ flex: 1, marginTop: 16 }}>
      <View layout={{ flexDirection: "row", alignItems: "center" }}>
        <TextInput
          ref={input}
          placeholder="What needs to be done?"
          layout={{ flex: 1, padding: 12 }}
          style={{ background: 0xffffffff, cornerRadius: 10 }}
          onTextChanged={(change) => setTitle(change.text)}
        />
        <Button label="Add" color={0x111827ff} onTap={addTodo} />
      </View>
      <Button
        label={showDoneOnly ? "Showing done todos · show all" : "Showing all todos · show done"}
        color={0x374151ff}
        onTap={() => setShowDoneOnly((value) => !value)}
      />
      {errorMessage ? <Text color={0xb91c1cff}>{errorMessage}</Text> : null}
      <ScrollView layout={{ flex: 1 }}>
        <ScrollViewContent layout={{ paddingBottom: 24 }}>
          {todos.length === 0 ? <Text color={0x6b7280ff}>No todos yet.</Text> : null}
          {todos.map((todo) => (
            <TodoRow
              key={todo.id}
              todo={todo}
              onToggle={() =>
                attempt(
                  () => db.update(app.todos, todo.id, { done: !todo.done }),
                  "You don't have permission to update this task",
                )
              }
              onDelete={() =>
                attempt(
                  () => db.delete(app.todos, todo.id),
                  "You don't have permission to delete this task",
                )
              }
            />
          ))}
        </ScrollViewContent>
      </ScrollView>
    </View>
  );
}
