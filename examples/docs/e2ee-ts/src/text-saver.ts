// #region e2ee-text-saver-ts
/** Text the person typed that Jazz doesn't have yet, and the text it was made from. */
export type Draft = {
  text: string;
  editedFrom: string;
  /** The text a save was storing when this was kept: after a restart, the row may have it already. */
  saving?: string;
};

type Options = {
  /** The text the editor starts from, as read from the row. */
  start: string;
  /**
   * Store `text`, made from `editedFrom`. Call `onStored` once the device has it. Resolves once the
   * server has confirmed it.
   */
  save: (text: string, editedFrom: string, onStored: () => void) => Promise<void>;
  /**
   * Show `text` in the editor: nothing typed is unsaved. If the editor already shows it, leave the
   * editor alone, because setting it again can move the cursor. While an input method is composing
   * text, don't change the editor. Once that's done, call `changed` if the person changed the text;
   * `show` is then called again after the save. Otherwise show the latest `text`. The text field and
   * ProseMirror helpers take care of all this.
   */
  show: (text: string) => void;
  /** A save was refused. The text stays in the editor, and the next change or `retry()` saves it. */
  onError: (error: unknown) => void;
  /**
   * Keep the draft on the device, or forget it (`undefined`). Without this, text typed after a save
   * that still waits is lost if the app closes.
   *
   * Jazz doesn't encrypt this copy: in `localStorage`, for example, the draft of an encrypted text
   * is stored as plain text, readable by anyone who can read the device's storage. Encrypt it
   * yourself, or leave `keep` out, if that isn't acceptable.
   */
  keep?: (draft: Draft | undefined) => void;
  /** A draft kept before the app was closed. */
  draft?: Draft;
};

/** Saves a text one save at a time, and collects what is typed meanwhile. */
export function textSaver({ start, save, show, onError, keep, draft }: Options) {
  let text = draft?.text ?? start;
  // If the row has the text that was being saved, the save arrived, and the draft follows it.
  let editedFrom = draft && draft.saving !== start ? draft.editedFrom : start;
  let storing: string | undefined;
  let latest: string | undefined;
  let saving: Promise<void> | undefined;

  const note = () => {
    if (storing !== undefined) keep?.({ text, editedFrom, saving: storing });
    else keep?.(text === editedFrom ? undefined : { text, editedFrom });
  };
  // Forget a draft whose save arrived.
  if (draft) note();

  async function run() {
    // Never ends in the step that starts it, which would leave `saving` set.
    await undefined;
    try {
      do {
        while (text !== editedFrom) {
          const next = text;
          const before = editedFrom;
          storing = next;
          note();
          try {
            await save(next, before, () => {
              // The device has it and sends it, even after a restart: what is typed now follows it.
              editedFrom = next;
              storing = undefined;
              note();
            });
            editedFrom = next;
          } catch (error) {
            // Nothing was stored: the next save has all of it, made from the same text.
            editedFrom = before;
            throw error;
          } finally {
            storing = undefined;
            note();
          }
        }
        text = editedFrom = latest ?? text;
        latest = undefined;
        show(text);
        // Showing it can bring in text the editor hadn't reported yet.
      } while (text !== editedFrom);
    } catch (error) {
      onError(error);
    } finally {
      saving = undefined;
    }
  }
  const retry = () => (saving ??= run());

  return {
    /**
     * The person changed the text. Call it on every change, with the text the editor showed before
     * it: while an input method is composing, that can be older than the last text given to `show`.
     */
    changed(value: string, shown = editedFrom) {
      if (text === editedFrom) editedFrom = shown;
      text = value;
      note();
      return retry();
    },
    /** A live query delivered the row's text. */
    delivered(value: string) {
      if (saving || text !== editedFrom) latest = value;
      else if (value !== text) show((text = editedFrom = value));
    },
    /** Save again what was refused, or a draft from before a restart. */
    retry,
  };
}
// #endregion e2ee-text-saver-ts
