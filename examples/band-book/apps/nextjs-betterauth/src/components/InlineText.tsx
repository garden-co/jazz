"use client";

import { useLayoutEffect, useRef, useState, type KeyboardEvent, type Ref } from "react";
import { textFieldSync, type TextFieldSync } from "jazz-tools/text-field";

export type InlineTextVariant = "title" | "heading" | "body";

/**
 * A borderless text area that reads as the text it edits, for page titles and
 * block text. Astryx has no inline-editing primitive, so this is the one local
 * control (see globals.css and the PR's design-system gaps).
 *
 * `textFieldSync` from jazz-tools keeps it and the row in step: each change is
 * reported with the value it was based on (so callers can send a minimal
 * splice), a synced value that is only a late echo of its own typing (a thin
 * client shows a write once the server applied it) is skipped, and any other
 * synced value is applied as a change, keeping the cursor with its text. The
 * field is uncontrolled, so only the sync sets its text.
 */
export function InlineText({
  value,
  label,
  variant = "body",
  placeholder,
  isReadOnly = false,
  hasAutoFocus = false,
  isChecked = false,
  inputRef,
  onChange,
  onKeyDown,
}: {
  value: string;
  label: string;
  variant?: InlineTextVariant;
  placeholder?: string;
  isReadOnly?: boolean;
  hasAutoFocus?: boolean;
  isChecked?: boolean;
  inputRef?: Ref<HTMLTextAreaElement>;
  onChange?: (next: string, base: string) => void;
  onKeyDown?: (event: KeyboardEvent<HTMLTextAreaElement>) => void;
}) {
  const element = useRef<HTMLTextAreaElement | null>(null);
  const sync = useRef<TextFieldSync | null>(null);
  // The field's first text, given once: React writes a changed `defaultValue`
  // into a field nobody typed in yet, bypassing the sync.
  const [initial] = useState(value);
  // The latest callback, so the sync is set up once per field.
  const changed = useRef(onChange);
  changed.current = onChange;

  // Browsers without `field-sizing: content` grow the area by hand.
  const resize = () => {
    const area = element.current;
    if (!area || CSS.supports("field-sizing", "content")) return;
    area.style.height = "auto";
    area.style.height = `${area.scrollHeight}px`;
  };

  // A layout effect, so the sync listens before the browser can deliver a
  // keystroke: `autoFocus` focuses the field as it mounts, and text typed
  // before the sync starts would become its base without being written.
  // Declared before the effect that applies values, so it runs first.
  useLayoutEffect(() => {
    const synced = textFieldSync(element.current!, {
      onChange: (next, { editedFrom }) => changed.current?.(next, editedFrom),
    });
    sync.current = synced;
    return () => synced.destroy();
  }, []);

  useLayoutEffect(() => {
    sync.current?.apply(value);
    resize();
  }, [value]);

  return (
    <textarea
      ref={(node) => {
        element.current = node;
        if (typeof inputRef === "function") inputRef(node);
        else if (inputRef) inputRef.current = node;
      }}
      className="bb-inline-text"
      data-variant={variant}
      data-checked={isChecked ? "true" : undefined}
      aria-label={label}
      rows={1}
      defaultValue={initial}
      placeholder={isReadOnly ? undefined : placeholder}
      readOnly={isReadOnly}
      autoFocus={hasAutoFocus}
      spellCheck
      onInput={resize}
      onKeyDown={onKeyDown}
    />
  );
}
