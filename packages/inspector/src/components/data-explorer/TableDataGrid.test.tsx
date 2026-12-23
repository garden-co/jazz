import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { PersistedWriteRejectedError, type WasmSchema } from "jazz-tools";
import { testApp } from "jazz-tools/testing";
import { Link, MemoryRouter, Route, Routes } from "react-router";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { TableDataGrid } from "./TableDataGrid";
import { DataExplorer } from "../../pages/data-explorer";

const mockUseAll = vi.fn();
const mockTransaction = vi.fn();
const mockTransactionWait = vi.fn();
const mockUpdate = vi.fn();
const mockInsert = vi.fn();
const mockDelete = vi.fn();
let currentRows: Array<Record<string, unknown>>;
let currentReferenceRowsByTable: Record<string, Array<Record<string, unknown>>>;
let currentTable: string;

function getContainingCell(element: HTMLElement | null): HTMLElement | null {
  return element?.closest('[role="gridcell"], td') ?? null;
}

function getContainingRow(element: HTMLElement | null): HTMLElement | null {
  return element?.closest('[role="row"], tr') ?? null;
}

function getCellsInRowContaining(text: string): HTMLElement[] {
  const row = getContainingRow(screen.getByText(text));
  expect(row).not.toBeNull();
  return within(row as HTMLElement).getAllByRole("gridcell");
}

function getCellsInRow(element: HTMLElement): HTMLElement[] {
  const row = getContainingRow(element);
  expect(row).not.toBeNull();
  return within(row as HTMLElement).getAllByRole("gridcell");
}

function getLastTodosQuery(): { _build: () => string } {
  return [...mockUseAll.mock.calls]
    .reverse()
    .map((call) => call[0] as { _build: () => string })
    .find((query) => {
      if (!query || typeof query !== "object" || !("_build" in query)) return false;
      return JSON.parse(query._build()).table === "todos";
    })!;
}

function getMockInsertId(index = 0): string {
  const options: unknown = mockInsert.mock.calls[index]?.[2];
  if (!options || typeof options !== "object" || !("id" in options)) {
    throw new Error(`Insert call ${index + 1} did not include an explicit id`);
  }
  if (typeof options.id !== "string") {
    throw new Error(`Insert call ${index + 1} included a non-string id`);
  }
  return options.id;
}

function renderGridUi() {
  return (
    <MemoryRouter initialEntries={["/data-explorer/todos/data"]}>
      <TableDataGrid />
    </MemoryRouter>
  );
}

function renderGrid() {
  return render(renderGridUi());
}

function renderRoutedGrid() {
  return render(
    <MemoryRouter initialEntries={["/data-explorer/todos/data"]}>
      <Routes>
        <Route path="data-explorer" element={<DataExplorer />}>
          <Route path=":table/data" element={<TableDataGrid />} />
          <Route
            path=":table/schema"
            element={<Link to="/data-explorer/todos/data">Return to data</Link>}
          />
        </Route>
      </Routes>
    </MemoryRouter>,
  );
}

const mockWasmSchema: WasmSchema = {
  todos: {
    columns: [
      { name: "title", column_type: { type: "Text" }, nullable: false },
      { name: "done", column_type: { type: "Boolean" }, nullable: false },
      {
        name: "maybe_done",
        column_type: { type: "Boolean" },
        nullable: true,
        default: { type: "Null" },
      },
      { name: "meta", column_type: { type: "Row", columns: [] }, nullable: true },
      { name: "owner_id", column_type: { type: "Uuid" }, nullable: true, references: "users" },
      { name: "blob", column_type: { type: "Bytea" }, nullable: true },
      {
        name: "status",
        column_type: { type: "Enum", variants: ["open", "closed"] },
        nullable: false,
        default: { type: "Text", value: "open" },
      },
    ],
  },
  users: {
    columns: [
      { name: "displayName", column_type: { type: "Text" }, nullable: false },
      { name: "email", column_type: { type: "Text" }, nullable: false },
    ],
  },
};

const bigintArrayApp = testApp({
  tables: { todos: { columns: { ranks: { array: "bigint" } } } },
});
let currentWasmSchema: WasmSchema = mockWasmSchema;
const initialMockTodoColumns = [...mockWasmSchema.todos.columns];

vi.mock("jazz-tools/react", () => ({
  useAll: (...args: unknown[]) => mockUseAll(...args),
  useDb: () => ({
    transaction: (...args: unknown[]) => mockTransaction(...args),
  }),
}));

vi.mock("../../contexts/devtools-context.js", () => ({
  useDevtoolsContext: () => ({
    wasmSchema: currentWasmSchema,
    runtime: "overlay",
  }),
}));

vi.mock("react-router", async () => {
  const actual = await vi.importActual<typeof import("react-router")>("react-router");
  return {
    ...actual,
    useParams: () => ({ table: currentTable }),
  };
});

describe("TableDataGrid", () => {
  afterEach(() => {
    cleanup();
    vi.useRealTimers();
  });

  beforeEach(() => {
    localStorage.clear();
    currentWasmSchema = mockWasmSchema;
    mockWasmSchema.todos.columns = [...initialMockTodoColumns];

    currentTable = "todos";
    currentRows = [
      {
        id: "row-2",
        title: "zeta",
        done: false,
        maybe_done: null,
        meta: { done: true },
        owner_id: "owner-a",
        blob: new Uint8Array([1, 2]),
        status: "open",
        $createdAt: new Date("2026-07-17T08:00:00.000Z"),
        $createdBy: "seed-user",
        $updatedAt: new Date("2026-07-17T09:00:00.000Z"),
        $updatedBy: "editor-user",
      },
      {
        id: "row-1",
        title: "alpha",
        done: true,
        maybe_done: true,
        meta: null,
        owner_id: "owner-b",
        blob: new Uint8Array([5, 6]),
        status: "closed",
        $createdAt: new Date("2026-07-16T08:00:00.000Z"),
        $createdBy: "import-user",
        $updatedAt: new Date("2026-07-16T09:00:00.000Z"),
        $updatedBy: "import-user",
      },
    ];
    currentReferenceRowsByTable = {
      users: [
        { id: "owner-a", displayName: "Alice", email: "alice@example.test" },
        { id: "owner-b", displayName: "Bob", email: "bob@example.test" },
      ],
    };

    mockTransaction.mockReset();
    mockTransactionWait.mockReset();
    mockUpdate.mockReset();
    mockInsert.mockReset();
    mockDelete.mockReset();
    mockTransactionWait.mockResolvedValue(undefined);
    mockTransaction.mockImplementation(
      async (
        callback: (tx: {
          kind: "mergeable";
          update: (...args: unknown[]) => unknown;
          insert: (...args: unknown[]) => unknown;
          delete: (...args: unknown[]) => unknown;
        }) => unknown,
      ) => {
        const value = await callback({
          kind: "mergeable",
          update: (...args: unknown[]) => mockUpdate(...args),
          insert: (...args: unknown[]) => mockInsert(...args),
          delete: (...args: unknown[]) => mockDelete(...args),
        });
        return {
          value,
          wait: (...args: unknown[]) => mockTransactionWait(...args),
        };
      },
    );
    mockUseAll.mockReset();
    mockUseAll.mockImplementation((query) => {
      const builtQuery =
        query &&
        typeof query === "object" &&
        "_build" in query &&
        typeof query._build === "function"
          ? JSON.parse(query._build())
          : null;

      if (!builtQuery || builtQuery.table === "todos") {
        return { data: currentRows, isLoading: false, error: null };
      }

      const tableRows = currentReferenceRowsByTable[builtQuery.table] ?? [];
      return {
        data: tableRows.filter((row) =>
          builtQuery.conditions.every(
            (condition: { column: string; op: string; value: unknown }) => {
              if (condition.op !== "eq") {
                return true;
              }
              return row[condition.column] === condition.value;
            },
          ),
        ),
        isLoading: false,
        error: null,
      };
    });
  });

  it("renders schema-derived columns and reactive rows", () => {
    renderGrid();

    expect(screen.queryByText("6 columns · 2 rows on page · 0 filters")).toBeNull();
    expect(screen.getByRole("region", { name: "Filter rows" })).not.toBeNull();
    // The toolbar actions are labelled via aria-label (their hover hint is now a
    // Popover-API tooltip, not a native title attribute).
    expect(screen.getByRole("link", { name: "Schema" })).not.toBeNull();
    expect(screen.getByRole("button", { name: "Customize columns" })).not.toBeNull();
    expect(screen.getByRole("button", { name: "Insert row" })).not.toBeNull();
    expect(screen.getByRole("button", { name: "Delete row(s)" })).not.toBeNull();
    expect(screen.getByRole("columnheader", { name: /ID/ })).not.toBeNull();
    expect(screen.getByRole("columnheader", { name: "title" })).not.toBeNull();
    expect(screen.getByRole("columnheader", { name: "done" })).not.toBeNull();
    expect(screen.getByRole("columnheader", { name: "meta" })).not.toBeNull();
    // Provenance is included by default after the row's own columns: the
    // timestamps, then who created and last changed the row (#5184).
    const dataColumnHeaders = screen
      .getAllByRole("columnheader")
      .map((header) => header.textContent ?? "")
      .filter((header) => header.length > 0);
    expect(dataColumnHeaders.slice(-4)).toEqual([
      "$createdAt",
      "$updatedAt",
      "$createdBy",
      "$updatedBy",
    ]);
    expect(screen.getByText("row-2")).not.toBeNull();
    expect(screen.getByText("zeta")).not.toBeNull();
    expect(screen.getByText('{"done":true}')).not.toBeNull();
    expect(screen.getByText("2026-07-17T08:00:00.000Z")).not.toBeNull();
    expect(screen.getByText("2026-07-17T09:00:00.000Z")).not.toBeNull();
    expect(screen.getByText("seed-user")).not.toBeNull();
    expect(screen.getByText("editor-user")).not.toBeNull();
    expect((screen.getByLabelText("Rows per page") as HTMLSelectElement).value).toBe("25");
  });

  it("shows subscription errors instead of presenting them as an empty table", () => {
    mockUseAll.mockReturnValue({
      data: undefined,
      isLoading: false,
      error: new Error("worker query failed"),
    });

    renderGrid();

    expect(screen.getByRole("alert").textContent).toContain(
      "Could not load rows: worker query failed",
    );
    expect(screen.queryByText("No rows")).toBeNull();
  });

  it("says why the overlay shows no rows of an app with encrypted columns", () => {
    mockUseAll.mockReturnValue({
      data: undefined,
      isLoading: false,
      error: new Error("this client can't open an app that declares end-to-end encryption yet"),
    });

    renderGrid();

    const alert = screen.getByRole("alert").textContent;
    expect(alert).toContain("This app has encrypted columns");
    expect(alert).toContain("/jazz/inspect/");
    expect(alert).not.toContain("Could not load rows");
  });

  it("marks encrypted columns, and offers no edit, sort or filter on them", () => {
    mockWasmSchema.todos.columns = initialMockTodoColumns.map((column) =>
      column.name === "title" || column.name === "done" ? { ...column, encrypted: true } : column,
    );
    currentRows = currentRows.map((row) => ({
      ...row,
      title: "[encrypted]",
      done: "[encrypted]",
    }));

    renderGrid();

    // Two columns, a boolean one among them, for each row.
    const cells = screen.getAllByText("encrypted");
    expect(cells).toHaveLength(currentRows.length * 2);
    expect(screen.queryByRole("checkbox", { name: /Toggle done/ })).toBeNull();
    fireEvent.doubleClick(getContainingCell(cells[0]!)!);
    expect(within(screen.getByRole("grid")).queryByRole("textbox")).toBeNull();

    const built = getLastTodosQuery()._build();
    fireEvent.click(screen.getByRole("columnheader", { name: "title" }));
    expect(getLastTodosQuery()._build()).toBe(built);

    expect(screen.queryByRole("option", { name: "title" })).toBeNull();
    expect(screen.getByRole("option", { name: "status" })).not.toBeNull();
  });

  it("can hide the creator and updater columns", () => {
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Customize columns" }));
    const createdByCheckbox = screen.getByRole("checkbox", { name: "Show $createdBy" });
    const updatedByCheckbox = screen.getByRole("checkbox", { name: "Show $updatedBy" });
    expect((createdByCheckbox as HTMLInputElement).checked).toBe(true);
    expect((updatedByCheckbox as HTMLInputElement).checked).toBe(true);

    fireEvent.click(createdByCheckbox);
    fireEvent.click(updatedByCheckbox);
    fireEvent.click(screen.getByRole("button", { name: "Apply" }));

    expect(screen.queryByRole("columnheader", { name: "$createdBy" })).toBeNull();
    expect(screen.queryByRole("columnheader", { name: "$updatedBy" })).toBeNull();
    const dataColumnHeaders = screen
      .getAllByRole("columnheader")
      .map((header) => header.textContent ?? "")
      .filter((header) => header.length > 0);
    expect(dataColumnHeaders.slice(-2)).toEqual(["$createdAt", "$updatedAt"]);
    expect(screen.queryByText("seed-user")).toBeNull();
    expect(screen.queryByText("editor-user")).toBeNull();
  });

  it("can hide and show a column", () => {
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Customize columns" }));
    expect(screen.getByRole("dialog", { name: "Customize columns" })).not.toBeNull();
    fireEvent.click(screen.getByRole("checkbox", { name: "Show done" }));
    fireEvent.click(screen.getByRole("button", { name: "Apply" }));
    expect(screen.queryByRole("columnheader", { name: "done" })).toBeNull();

    fireEvent.click(screen.getByRole("button", { name: "Customize columns" }));
    fireEvent.click(screen.getByRole("checkbox", { name: "Show done" }));
    fireEvent.click(screen.getByRole("button", { name: "Apply" }));
    expect(screen.getByRole("columnheader", { name: "done" })).not.toBeNull();
  });

  it("reorders a column", () => {
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Customize columns" }));
    fireEvent.click(screen.getByRole("button", { name: "Move owner_id up" }));
    fireEvent.click(screen.getByRole("button", { name: "Apply" }));

    const headers = screen.getAllByRole("columnheader").map((header) => header.textContent ?? "");
    expect(headers.indexOf("owner_id")).toBeLessThan(headers.indexOf("meta"));
  });

  it("restores column choices after remounting", () => {
    const { unmount } = renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Customize columns" }));
    fireEvent.click(screen.getByRole("checkbox", { name: "Show done" }));
    fireEvent.click(screen.getByRole("button", { name: "Move owner_id up" }));
    fireEvent.click(screen.getByRole("button", { name: "Apply" }));

    expect(localStorage.length).toBe(1);
    expect(
      JSON.parse(
        localStorage.getItem("jazz.inspector.dataExplorer.columnPreferences.todos") ?? "[]",
      ),
    ).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ id: "done", visible: false }),
        expect.objectContaining({ id: "owner_id", visible: true }),
      ]),
    );

    unmount();
    renderGrid();

    expect(screen.queryByRole("columnheader", { name: "done" })).toBeNull();
    const restoredHeaders = screen
      .getAllByRole("columnheader")
      .map((header) => header.textContent ?? "");
    expect(restoredHeaders.indexOf("owner_id")).toBeLessThan(restoredHeaders.indexOf("meta"));
  });

  it("discards draft column changes when customization is cancelled", () => {
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Customize columns" }));
    fireEvent.click(screen.getByRole("checkbox", { name: "Show title" }));
    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));

    expect(screen.getByRole("columnheader", { name: "title" })).not.toBeNull();
  });

  it("renders null cell values with a marker", () => {
    renderGrid();

    const row = getContainingRow(screen.getByText("row-1"));
    expect(row).not.toBeNull();

    const nullMarker = within(row as HTMLElement).getByText("<null>");
    expect(getContainingCell(nullMarker)).not.toBeNull();
  });

  it("renders reference cells as links to the related table filtered by id", () => {
    renderGrid();

    expect(screen.getByText("Alice")).not.toBeNull();
    const relationLink = screen.getByRole("link", { name: "Open Alice in users" });
    const href = relationLink.getAttribute("href");
    expect(href).not.toBeNull();

    const url = new URL(href!, "https://inspector.test");
    expect(url.pathname).toBe("/data-explorer/users/data");
    expect(JSON.parse(url.searchParams.get("filters") ?? "[]")).toMatchObject([
      {
        column: "id",
        operator: "eq",
        value: "owner-a",
      },
    ]);
  });

  it("updates query sorting when a sortable column header is clicked", () => {
    renderGrid();

    const firstQuery = mockUseAll.mock.calls[0]?.[0] as { _build: () => string };
    expect(JSON.parse(firstQuery._build())).toMatchObject({
      select: ["*", "$createdAt", "$updatedAt", "$createdBy", "$updatedBy"],
      orderBy: [["id", "asc"]],
      limit: 26,
      offset: 0,
    });

    const titleHeader = screen.getByRole("columnheader", { name: "title" });
    fireEvent.click(titleHeader);

    const sortedQuery = getLastTodosQuery();
    expect(JSON.parse(sortedQuery._build())).toMatchObject({
      orderBy: [["title", "asc"]],
      limit: 26,
      offset: 0,
    });
  });

  it("leaves local-read source selection to the injected Inspector provider", () => {
    renderGrid();

    const options = mockUseAll.mock.calls[0]?.[1];
    expect(options).toBeDefined();
    expect(Object.keys(options as object)).toEqual([]);
    expect(Object.getOwnPropertySymbols(options as object)).toHaveLength(0);
  });

  it("adds a where clause and compiles it into query conditions", () => {
    renderGrid();

    fireEvent.change(screen.getByLabelText("Column"), { target: { value: "title" } });
    fireEvent.change(screen.getByLabelText("Operator"), { target: { value: "contains" } });
    fireEvent.change(screen.getByLabelText("Value"), { target: { value: "alpha" } });
    fireEvent.click(screen.getByRole("button", { name: "Add where clause" }));

    const filteredQuery = getLastTodosQuery();
    expect(JSON.parse(filteredQuery._build())).toMatchObject({
      conditions: [{ column: "title", op: "contains", value: "alpha" }],
      orderBy: [["id", "asc"]],
      limit: 26,
      offset: 0,
    });
  });

  it("preserves exact BigInt filter values through URL and query serialization", async () => {
    mockWasmSchema.todos.columns = [
      ...initialMockTodoColumns,
      { name: "rank", column_type: { type: "BigInt" }, nullable: false },
    ];
    currentRows = currentRows.map((row) => ({ ...row, rank: 1n }));

    renderGrid();

    fireEvent.change(screen.getByLabelText("Column"), { target: { value: "rank" } });
    fireEvent.change(screen.getByLabelText("Operator"), { target: { value: "in" } });
    fireEvent.change(screen.getByLabelText("Value"), {
      target: { value: "9007199254740993, -9007199254740993" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Add where clause" }));

    await waitFor(() => {
      const filteredQuery = getLastTodosQuery();
      expect(JSON.parse(filteredQuery._build())).toMatchObject({
        conditions: [
          {
            column: "rank",
            op: "in",
            value: ["9007199254740993", "-9007199254740993"],
          },
        ],
      });
    });
  });
  it("renders Array<BigInt> values exactly and animates a changed cell", () => {
    vi.useFakeTimers();
    currentWasmSchema = bigintArrayApp.wasmSchema;
    currentRows = currentRows.map((row, index) => ({
      ...row,
      ranks: index === 0 ? [9007199254740993n] : row.ranks,
    }));

    const { rerender } = renderGrid();

    expect(screen.getByText("[9007199254740993]")).not.toBeNull();

    currentRows = currentRows.map((row, index) => ({
      ...row,
      ranks: index === 0 ? [-9223372036854775808n] : row.ranks,
    }));
    rerender(renderGridUi());

    const changedCell = getContainingCell(screen.getByText("[-9223372036854775808]"));
    expect(changedCell?.dataset.cellChangeState).toBe("updated");

    act(() => {
      vi.advanceTimersByTime(1_300);
    });

    expect(
      getContainingCell(screen.getByText("[-9223372036854775808]"))?.dataset.cellChangeState,
    ).toBeUndefined();
  });

  it("edits text cells in place and saves from the banner", async () => {
    renderGrid();

    const titleCell = screen.getByRole("gridcell", { name: "zeta" });
    fireEvent.click(titleCell);
    expect(getContainingRow(screen.getByText("zeta"))?.className).toContain("rowSelected");

    fireEvent.doubleClick(titleCell);
    const titleEditor = screen.getByLabelText("Edit title");
    fireEvent.change(titleEditor, { target: { value: "zeta updated" } });
    fireEvent.blur(titleEditor);

    expect(screen.getByText("Queued")).not.toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(mockUpdate).toHaveBeenCalledWith(
        expect.objectContaining({ _table: "todos" }),
        "row-2",
        expect.objectContaining({
          title: "zeta updated",
        }),
      );
      expect(mockTransactionWait).toHaveBeenCalledWith({ tier: "local" });
    });
  });

  it("settles queued edits filtered out by schema drift without opening a transaction", async () => {
    const { rerender } = renderGrid();

    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "zeta" }));
    fireEvent.change(screen.getByLabelText("Edit title"), {
      target: { value: "stale title draft" },
    });
    fireEvent.blur(screen.getByLabelText("Edit title"));
    expect(screen.getByText("1 edit across 1 row")).not.toBeNull();

    mockWasmSchema.todos.columns = initialMockTodoColumns.filter(
      (column) => column.name !== "title",
    );
    rerender(renderGridUi());
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(screen.queryByRole("button", { name: "Save changes" })).toBeNull();
    });
    expect(mockTransaction).not.toHaveBeenCalled();
    expect(mockTransactionWait).not.toHaveBeenCalled();
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("creates new transaction work after a definitive authority rejection", async () => {
    mockTransactionWait.mockRejectedValueOnce(
      new PersistedWriteRejectedError(
        "rejected-save" as never,
        "permission_denied",
        "save rejected by policy",
      ),
    );
    renderGrid();

    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "zeta" }));
    fireEvent.change(screen.getByLabelText("Edit title"), {
      target: { value: "zeta updated" },
    });
    fireEvent.blur(screen.getByLabelText("Edit title"));
    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "alpha" }));
    fireEvent.change(screen.getByLabelText("Edit title"), {
      target: { value: "alpha updated" },
    });
    fireEvent.blur(screen.getByLabelText("Edit title"));

    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => {
      expect(screen.getByRole("alert").textContent).toContain("save rejected by policy");
      expect(screen.getByText("2 edits across 2 rows")).not.toBeNull();
    });
    expect(mockTransaction).toHaveBeenCalledTimes(1);
    expect(mockUpdate).toHaveBeenCalledTimes(2);

    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => {
      expect(mockTransaction).toHaveBeenCalledTimes(2);
      expect(mockUpdate).toHaveBeenCalledTimes(4);
      expect(screen.queryByRole("button", { name: "Save changes" })).toBeNull();
    });
  });

  it("does not open an inline editor for boolean cells", () => {
    renderGrid();

    const doneCell = getContainingCell(
      screen.getByRole("checkbox", { name: "Toggle done for row-2" }),
    );
    expect(doneCell).not.toBeNull();

    fireEvent.doubleClick(doneCell as HTMLElement);

    expect(screen.queryByLabelText("Edit done")).toBeNull();
  });

  it("shows a checkbox for nullable boolean null cells after double click", async () => {
    renderGrid();

    const row = getContainingRow(screen.getByText("row-2"));
    expect(row).not.toBeNull();
    const nullMarker = within(row as HTMLElement).getByText("<null>");
    const nullCell = getContainingCell(nullMarker);
    expect(nullCell).not.toBeNull();

    fireEvent.doubleClick(nullCell as HTMLElement);

    const maybeDoneCheckbox = within(
      getContainingRow(screen.getByText("row-2")) as HTMLElement,
    ).getByRole("checkbox", { name: "Toggle maybe_done for row-2" });
    expect((maybeDoneCheckbox as HTMLInputElement).checked).toBe(false);

    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(mockUpdate).toHaveBeenCalledWith(
        expect.objectContaining({ _table: "todos" }),
        "row-2",
        expect.objectContaining({
          maybe_done: false,
        }),
      );
    });
  });

  it("sets nullable boolean cells back to NULL from the cross action", async () => {
    renderGrid();

    const maybeDoneCheckbox = screen.getByRole("checkbox", {
      name: "Toggle maybe_done for row-1",
    });
    expect((maybeDoneCheckbox as HTMLInputElement).checked).toBe(true);

    fireEvent.click(screen.getByRole("button", { name: "Set maybe_done to NULL for row-1" }));

    expect(
      within(getContainingRow(screen.getByText("row-1")) as HTMLElement).getAllByText("<null>")
        .length,
    ).toBeGreaterThanOrEqual(1);

    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(mockUpdate).toHaveBeenCalledWith(
        expect.objectContaining({ _table: "todos" }),
        "row-1",
        expect.objectContaining({
          maybe_done: null,
        }),
      );
    });
  });

  it("opens select-backed editors when edit mode starts", () => {
    const selectPrototype = HTMLSelectElement.prototype as HTMLSelectElement & {
      showPicker?: () => void;
    };
    const originalShowPicker = selectPrototype.showPicker;
    const showPicker = vi.fn();
    selectPrototype.showPicker = showPicker;

    try {
      renderGrid();

      fireEvent.doubleClick(screen.getByRole("gridcell", { name: "open" }));

      expect(screen.getByLabelText("Edit status")).not.toBeNull();
      expect(showPicker).toHaveBeenCalledTimes(1);
    } finally {
      if (originalShowPicker) {
        selectPrototype.showPicker = originalShowPicker;
      } else {
        Reflect.deleteProperty(selectPrototype, "showPicker");
      }
    }
  });

  it("preserves queued inline edits when the current row live-updates", async () => {
    const { rerender } = renderGrid();

    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "zeta" }));
    const editor = screen.getByLabelText("Edit title");
    fireEvent.change(editor, { target: { value: "local draft" } });
    fireEvent.blur(editor);

    currentRows = [{ ...currentRows[0], title: "server pushed update" }, currentRows[1]!];
    rerender(renderGridUi());

    expect(screen.getByText("local draft")).not.toBeNull();
    expect(screen.queryByText("server pushed update")).toBeNull();
  });

  it("keeps an active inline editor open when the current row live-updates", async () => {
    const { rerender } = renderGrid();

    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "zeta" }));
    fireEvent.change(screen.getByLabelText("Edit title"), {
      target: { value: "local draft" },
    });

    currentRows = [{ ...currentRows[0], title: "server pushed update" }, currentRows[1]!];
    rerender(renderGridUi());

    await waitFor(() => {
      expect((screen.getByLabelText("Edit title") as HTMLInputElement).value).toBe("local draft");
    });
  });

  it("sets nullable columns to NULL from the inline editor action", async () => {
    renderGrid();

    fireEvent.doubleClick(screen.getByRole("gridcell", { name: '{"done":true}' }));
    expect(screen.queryByRole("checkbox", { name: "Set meta to NULL" })).toBeNull();

    fireEvent.click(screen.getByRole("button", { name: "Set meta to NULL" }));

    await waitFor(() => {
      expect(screen.queryByLabelText("Edit meta")).toBeNull();
    });

    expect(
      within(getContainingRow(screen.getByText("row-2")) as HTMLElement).getAllByText("<null>")
        .length,
    ).toBeGreaterThanOrEqual(1);

    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(mockUpdate).toHaveBeenCalledWith(
        expect.objectContaining({ _table: "todos" }),
        "row-2",
        expect.objectContaining({
          meta: null,
        }),
      );
      expect(mockTransactionWait).toHaveBeenCalledWith({ tier: "local" });
    });
  });

  it("queues inline cell edits on double click and saves them from the banner", async () => {
    renderGrid();

    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "zeta" }));
    const editor = screen.getByLabelText("Edit title");
    fireEvent.change(editor, { target: { value: "zeta queued" } });
    fireEvent.blur(editor);

    expect(screen.getByText("Queued")).not.toBeNull();
    expect(screen.getByText("1 edit across 1 row")).not.toBeNull();
    expect(screen.getByText("zeta queued")).not.toBeNull();
    expect(mockUpdate).not.toHaveBeenCalled();

    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(mockUpdate).toHaveBeenCalledWith(
        expect.objectContaining({ _table: "todos" }),
        "row-2",
        expect.objectContaining({
          title: "zeta queued",
        }),
      );
      expect(mockTransactionWait).toHaveBeenCalledWith({ tier: "local" });
    });

    expect(screen.queryByText(/queued change across/i)).toBeNull();
  });

  it("renders boolean table cells as always-on checkboxes and saves queued toggles", async () => {
    renderGrid();

    const checkbox = screen.getByRole("checkbox", { name: "Toggle done for row-2" });
    expect((checkbox as HTMLInputElement).checked).toBe(false);

    fireEvent.click(checkbox);

    expect(screen.getByText("Queued")).not.toBeNull();
    expect(screen.getByText("1 edit across 1 row")).not.toBeNull();
    expect(mockUpdate).not.toHaveBeenCalled();

    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(mockUpdate).toHaveBeenCalledWith(
        expect.objectContaining({ _table: "todos" }),
        "row-2",
        expect.objectContaining({
          done: true,
        }),
      );
      expect(mockTransactionWait).toHaveBeenCalledWith({ tier: "local" });
    });
  });

  it("does not queue row deletion when backspace is pressed inside an active cell editor", () => {
    render(
      <MemoryRouter initialEntries={["/data-explorer/todos/data"]}>
        <TableDataGrid />
      </MemoryRouter>,
    );

    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "zeta" }));

    const editor = screen.getByLabelText("Edit title");
    fireEvent.keyDown(editor, { key: "Backspace" });

    expect(screen.queryByText(/row will be deleted/i)).toBeNull();
    expect(screen.getByLabelText("Edit title")).not.toBeNull();
  });

  it("uses uncapped flexible widths so visible data columns can fill the grid", () => {
    renderGrid();

    const titleMeasuringCell = document.querySelector(
      '[data-measuring-cell-key="title"]',
    ) as HTMLElement | null;
    expect(titleMeasuringCell).not.toBeNull();
    expect(titleMeasuringCell?.style.minWidth).toBe("120px");
    expect(titleMeasuringCell?.style.maxWidth).toBe("");
  });

  it("renders without frozen columns so actions stay last and id scrolls normally", () => {
    renderGrid();

    expect(document.querySelector(".rdg-cell-frozen")).toBeNull();
  });

  it("bounds binary cell text and tooltips to a hex preview", () => {
    const bytes = new Uint8Array(300_877).fill(255);
    bytes.set([0, 1, 10, 16]);
    currentRows = [
      { ...currentRows[0], blob: bytes },
      { ...currentRows[1], blob: new Uint8Array() },
    ];
    const { rerender } = renderGrid();
    const preview = `${bytes.length.toLocaleString()} bytes · 00 01 0a 10 ${"ff ".repeat(11)}ff …`;
    expect(screen.getByText(preview).getAttribute("title")).toBe(preview);
    expect(screen.getByText("0 bytes").getAttribute("title")).toBe("0 bytes");

    // The preview stays the same, but an edit beyond its prefix is still a change.
    const changed = bytes.slice();
    changed[changed.length - 1] = 0;
    currentRows = [{ ...currentRows[0], blob: changed }, currentRows[1]!];
    rerender(renderGridUi());
    expect(getContainingCell(screen.getByText(preview))?.dataset.cellChangeState).toBe("updated");
  });

  it("shows short binary values completely", () => {
    renderGrid();
    expect(screen.getByText("2 bytes · 01 02").getAttribute("title")).toBe("2 bytes · 01 02");
  });

  it("marks changed cells so live updates can pulse", () => {
    vi.useFakeTimers();
    const { rerender } = renderGrid();

    currentRows = [{ ...currentRows[0], title: "zeta updated live" }, currentRows[1]!];
    rerender(renderGridUi());

    const changedCell = getContainingCell(screen.getByText("zeta updated live"));
    expect(changedCell?.getAttribute("data-cell-change-state")).toBe("updated");

    act(() => {
      vi.advanceTimersByTime(1_300);
    });

    expect(getContainingCell(screen.getByText("zeta updated live"))?.dataset.cellChangeState).toBe(
      undefined,
    );
  });

  it("highlights rows that were inserted by a live update", () => {
    vi.useFakeTimers();
    const { rerender } = renderGrid();

    currentRows = [
      {
        id: "row-3",
        title: "brand new",
        done: false,
        meta: null,
        owner_id: "owner-c",
        blob: null,
      },
      ...currentRows,
    ];
    rerender(renderGridUi());

    expect(getContainingRow(screen.getByText("row-3"))?.getAttribute("data-row-change-state")).toBe(
      "added",
    );

    act(() => {
      vi.advanceTimersByTime(2_100);
    });

    expect(getContainingRow(screen.getByText("row-3"))?.dataset.rowChangeState).toBe(undefined);
  });

  it("does not highlight rows when the first result set loads", () => {
    currentRows = [];
    const { rerender } = renderGrid();

    currentRows = [
      {
        id: "row-3",
        title: "brand new",
        done: false,
        meta: null,
        owner_id: "owner-c",
        blob: null,
      },
      {
        id: "row-2",
        title: "zeta",
        done: false,
        meta: { done: true },
        owner_id: "owner-a",
        blob: new Uint8Array([1, 2]),
      },
      {
        id: "row-1",
        title: "alpha",
        done: true,
        meta: null,
        owner_id: "owner-b",
        blob: new Uint8Array([5, 6]),
      },
    ];
    rerender(renderGridUi());

    expect(getContainingRow(screen.getByText("row-3"))?.dataset.rowChangeState).toBe(undefined);
    expect(getContainingRow(screen.getByText("row-2"))?.dataset.rowChangeState).toBe(undefined);
    expect(getContainingRow(screen.getByText("row-1"))?.dataset.rowChangeState).toBe(undefined);
  });

  it("keeps removed rows around briefly so they can animate out", () => {
    vi.useFakeTimers();
    const { rerender } = renderGrid();

    // before: row-2, row-1
    // after:  row-1
    // row-2 should stay rendered long enough to fade out.
    currentRows = [currentRows[1]!];
    rerender(renderGridUi());

    expect(getContainingRow(screen.getByText("row-2"))?.getAttribute("data-row-change-state")).toBe(
      "removed",
    );

    act(() => {
      vi.advanceTimersByTime(700);
    });

    expect(screen.queryByText("row-2")).toBeNull();
  });

  it("keeps staged mutations scoped to their routed table", async () => {
    const { rerender } = renderGrid();
    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));
    expect(screen.getByText("1 staged insert")).not.toBeNull();

    currentTable = "users";
    currentRows = [];
    rerender(renderGridUi());

    await waitFor(() => {
      expect(screen.queryByText("1 staged insert")).toBeNull();
      expect(screen.queryByRole("button", { name: "Save changes" })).toBeNull();
    });
    expect(mockInsert).not.toHaveBeenCalled();
    expect(mockUpdate).not.toHaveBeenCalled();
    expect(mockDelete).not.toHaveBeenCalled();

    currentTable = "todos";
    currentRows = [
      {
        id: "row-2",
        title: "zeta",
        done: false,
        maybe_done: null,
        meta: { done: true },
        owner_id: "owner-a",
        blob: new Uint8Array([1, 2]),
        status: "open",
      },
    ];
    rerender(renderGridUi());

    expect(screen.getByText("1 staged insert")).not.toBeNull();
  });

  it("keeps a completed save scoped to its originating table after navigation", async () => {
    let resolveSave: (() => void) | undefined;
    mockTransactionWait.mockImplementationOnce(
      () =>
        new Promise<void>((resolve) => {
          resolveSave = resolve;
        }),
    );
    mockTransactionWait.mockImplementationOnce(() => Promise.reject(new Error("B save failed")));
    const { rerender } = renderGrid();

    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "zeta" }));
    fireEvent.change(screen.getByLabelText("Edit title"), { target: { value: "A draft" } });
    fireEvent.blur(screen.getByLabelText("Edit title"));
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(mockUpdate).toHaveBeenCalledTimes(1));

    currentTable = "users";
    currentRows = [];
    rerender(renderGridUi());
    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "Alice" }));
    fireEvent.change(screen.getByLabelText("Edit displayName"), { target: { value: "B draft" } });
    fireEvent.blur(screen.getByLabelText("Edit displayName"));
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(screen.getByRole("alert").textContent).toContain("B save failed"));

    await act(async () => resolveSave?.());

    expect(screen.getByText("B draft")).not.toBeNull();
    expect(screen.getByText("1 edit across 1 row")).not.toBeNull();
    expect(screen.getByRole("alert").textContent).toContain("B save failed");

    currentTable = "todos";
    currentRows = [{ id: "row-2", title: "zeta", done: false, maybe_done: null, status: "open" }];
    rerender(renderGridUi());
    await waitFor(() => expect(screen.queryByRole("button", { name: "Save changes" })).toBeNull());
  });

  it("preserves a later same-table edit when an earlier save completes", async () => {
    let resolveSave: (() => void) | undefined;
    mockTransactionWait.mockImplementationOnce(
      () =>
        new Promise<void>((resolve) => {
          resolveSave = resolve;
        }),
    );
    renderGrid();
    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "zeta" }));
    fireEvent.change(screen.getByLabelText("Edit title"), { target: { value: "submitted" } });
    fireEvent.blur(screen.getByLabelText("Edit title"));
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(mockUpdate).toHaveBeenCalledTimes(1));

    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "submitted" }));
    fireEvent.change(screen.getByLabelText("Edit title"), { target: { value: "temporary" } });
    fireEvent.blur(screen.getByLabelText("Edit title"));
    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "temporary" }));
    fireEvent.change(screen.getByLabelText("Edit title"), { target: { value: "submitted" } });
    fireEvent.blur(screen.getByLabelText("Edit title"));
    await act(async () => resolveSave?.());

    expect(screen.getByText("submitted")).not.toBeNull();
    expect(screen.getByRole("button", { name: "Save changes" })).not.toBeNull();
  });

  it("admits only one same-table save before React disables the button", async () => {
    let resolveSave: (() => void) | undefined;
    mockTransactionWait.mockImplementationOnce(
      () =>
        new Promise<void>((resolve) => {
          resolveSave = resolve;
        }),
    );
    renderGrid();
    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "zeta" }));
    fireEvent.change(screen.getByLabelText("Edit title"), { target: { value: "draft" } });
    fireEvent.blur(screen.getByLabelText("Edit title"));
    const save = screen.getByRole("button", { name: "Save changes" });
    fireEvent.click(save);
    fireEvent.click(save);
    await waitFor(() => expect(mockUpdate).toHaveBeenCalledTimes(1));
    await act(async () => resolveSave?.());
  });

  it("keeps a failed save error scoped to its originating table after navigation", async () => {
    let rejectSave: ((error: Error) => void) | undefined;
    mockTransactionWait.mockImplementationOnce(
      () =>
        new Promise<void>((_resolve, reject) => {
          rejectSave = reject;
        }),
    );
    const { rerender } = renderGrid();

    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "zeta" }));
    fireEvent.change(screen.getByLabelText("Edit title"), { target: { value: "A draft" } });
    fireEvent.blur(screen.getByLabelText("Edit title"));
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(mockUpdate).toHaveBeenCalledTimes(1));

    currentTable = "users";
    currentRows = [];
    rerender(renderGridUi());
    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "Alice" }));
    fireEvent.change(screen.getByLabelText("Edit displayName"), { target: { value: "B draft" } });
    fireEvent.blur(screen.getByLabelText("Edit displayName"));

    await act(async () => rejectSave?.(new Error("A save failed")));

    expect(screen.getByText("B draft")).not.toBeNull();
    expect(screen.queryByText("A save failed")).toBeNull();

    currentTable = "todos";
    currentRows = [{ id: "row-2", title: "zeta", done: false, maybe_done: null, status: "open" }];
    rerender(renderGridUi());
    expect(screen.getByText("A draft")).not.toBeNull();
    expect(screen.getByRole("alert").textContent).toContain("A save failed");
  });

  it("keeps an ambiguous save visibly pending across the schema route", async () => {
    let rejectSave: ((error: Error) => void) | undefined;
    mockTransactionWait.mockImplementationOnce(
      () =>
        new Promise<void>((_resolve, reject) => {
          rejectSave = reject;
        }),
    );
    renderRoutedGrid();
    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "zeta" }));
    fireEvent.change(screen.getByLabelText("Edit title"), { target: { value: "route draft" } });
    fireEvent.blur(screen.getByLabelText("Edit title"));
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(mockUpdate).toHaveBeenCalledTimes(1));
    fireEvent.click(screen.getByRole("link", { name: "Schema" }));
    expect(screen.getByText("Return to data")).not.toBeNull();
    await act(async () => rejectSave?.(new Error("route save confirmation failed")));
    fireEvent.click(screen.getByRole("link", { name: "Return to data" }));

    expect(screen.getByText("route draft")).not.toBeNull();
    expect(screen.getByText("Confirmation pending")).not.toBeNull();
    expect(screen.getByRole("alert").textContent).toContain("route save confirmation failed");
    expect((screen.getByRole("button", { name: "Discard" }) as HTMLButtonElement).disabled).toBe(
      true,
    );

    fireEvent.click(screen.getByRole("button", { name: "Retry confirmation" }));
    await waitFor(() => {
      expect(mockTransactionWait).toHaveBeenCalledTimes(2);
      expect(screen.queryByText("Confirmation pending")).toBeNull();
    });
    expect(mockTransaction).toHaveBeenCalledTimes(1);
    expect(mockUpdate).toHaveBeenCalledTimes(1);
  });

  it("retains a deferred save success across the schema route", async () => {
    let resolveSave: (() => void) | undefined;
    mockTransactionWait.mockImplementationOnce(
      () =>
        new Promise<void>((resolve) => {
          resolveSave = resolve;
        }),
    );
    renderRoutedGrid();
    fireEvent.doubleClick(screen.getByRole("gridcell", { name: "zeta" }));
    fireEvent.change(screen.getByLabelText("Edit title"), { target: { value: "route draft" } });
    fireEvent.blur(screen.getByLabelText("Edit title"));
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(mockUpdate).toHaveBeenCalledTimes(1));
    fireEvent.click(screen.getByRole("link", { name: "Schema" }));
    await act(async () => resolveSave?.());
    fireEvent.click(screen.getByRole("link", { name: "Return to data" }));
    expect(screen.queryByRole("button", { name: "Save changes" })).toBeNull();
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("leaves an untouched nullable Boolean without a default null when inserting", async () => {
    mockWasmSchema.todos.columns = initialMockTodoColumns.map((column) =>
      column.name === "maybe_done"
        ? { name: "maybe_done", column_type: { type: "Boolean" }, nullable: true }
        : column,
    );
    renderGrid();
    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));
    const stagedCells = getCellsInRowContaining("staged");
    expect(within(stagedCells[3] as HTMLElement).getByText("<null>")).not.toBeNull();
    fireEvent.doubleClick(stagedCells[1] as HTMLElement);
    fireEvent.change(screen.getByLabelText("Edit title"), { target: { value: "new todo" } });
    fireEvent.blur(screen.getByLabelText("Edit title"));
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(mockInsert).toHaveBeenCalledTimes(1));
    expect(mockInsert.mock.calls[0]?.[1]).not.toHaveProperty("maybe_done");
    expect(mockInsert.mock.calls[0]?.[1]).toEqual({ title: "new todo", done: false });
  });

  it("appends a staged insert row and inserts it from the banner", async () => {
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));

    expect(screen.getByText("staged")).not.toBeNull();
    expect(screen.getByText("1 staged insert")).not.toBeNull();
    expect(screen.queryByRole("heading", { name: "Insert row" })).toBeNull();

    const stagedCells = getCellsInRowContaining("staged");
    const initialStagedRow = getContainingRow(screen.getByText("staged"));
    expect(initialStagedRow).not.toBeNull();
    const statusCell = stagedCells[7];
    expect(statusCell).not.toBeUndefined();
    expect(within(statusCell as HTMLElement).getByText("open")).not.toBeNull();
    // italic <null>, actual value omitted until edited
    const unsetTitle = within(stagedCells[1] as HTMLElement).getByText("<null>");
    expect(unsetTitle.tagName).toBe("I");
    expect(unsetTitle.getAttribute("data-cell-value-state")).toBe("unset");
    // Default-backed <null> values are rendered as ordinary cells.
    const defaultNull = within(stagedCells[3] as HTMLElement).getByText("<null>");
    expect(defaultNull.tagName).toBe("DIV");
    expect(defaultNull.getAttribute("data-cell-value-state")).toBeNull();
    // regular <null>, nullable field is left untouched until edited
    const nullableNull = within(stagedCells[4] as HTMLElement).getByText("<null>");
    expect(nullableNull.tagName).toBe("DIV");
    expect(nullableNull.getAttribute("data-cell-value-state")).toBeNull();
    const doneCheckbox = within(initialStagedRow as HTMLElement).getByRole("checkbox", {
      name: "Toggle done for staged insert",
    });
    expect((doneCheckbox as HTMLInputElement).checked).toBe(false);

    fireEvent.doubleClick(stagedCells[1] as HTMLElement);
    const titleEditor = screen.getByLabelText("Edit title");
    fireEvent.change(titleEditor, { target: { value: "new todo" } });
    fireEvent.blur(titleEditor);

    const stagedRow = getContainingRow(screen.getByText("staged"));
    expect(stagedRow).not.toBeNull();
    fireEvent.click(
      within(stagedRow as HTMLElement).getByRole("checkbox", {
        name: "Toggle done for staged insert",
      }),
    );

    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(mockInsert).toHaveBeenCalledWith(
        expect.objectContaining({ _table: "todos" }),
        {
          title: "new todo",
          done: true,
        },
        {
          id: expect.stringMatching(
            /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i,
          ),
        },
      );
      expect(mockTransactionWait).toHaveBeenCalledWith({ tier: "local" });
    });

    expect(mockInsert.mock.calls[0]?.[1]).not.toHaveProperty("status");
  });

  it("keeps an ambiguous insert non-discardable and submits later edits only after confirmation", async () => {
    mockTransactionWait.mockRejectedValueOnce(new Error("connection closed after commit"));
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));
    const stagedCells = getCellsInRowContaining("staged");
    fireEvent.doubleClick(stagedCells[1] as HTMLElement);
    fireEvent.change(screen.getByLabelText("Edit title"), {
      target: { value: "submitted before ambiguity" },
    });
    fireEvent.blur(screen.getByLabelText("Edit title"));
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(screen.getByRole("alert").textContent).toContain("connection closed after commit");
    });
    expect(screen.getByText("Confirmation pending")).not.toBeNull();
    expect(mockTransaction).toHaveBeenCalledTimes(1);
    expect(mockInsert).toHaveBeenCalledTimes(1);
    expect(mockUpdate).not.toHaveBeenCalled();
    const insertedId = getMockInsertId();
    expect(insertedId).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i,
    );

    const discard = screen.getByRole("button", { name: "Discard" });
    expect((discard as HTMLButtonElement).disabled).toBe(true);
    fireEvent.click(discard);
    expect(screen.getByText("1 staged insert")).not.toBeNull();

    fireEvent.doubleClick(getCellsInRowContaining("staged")[1] as HTMLElement);
    fireEvent.change(screen.getByLabelText("Edit title"), {
      target: { value: "edited after ambiguous save" },
    });
    fireEvent.blur(screen.getByLabelText("Edit title"));
    expect(screen.getByText("1 staged insert")).not.toBeNull();

    fireEvent.click(screen.getByRole("button", { name: "Retry confirmation" }));
    await waitFor(() => {
      expect(mockTransactionWait).toHaveBeenCalledTimes(2);
      expect(screen.queryByText("Confirmation pending")).toBeNull();
      expect(screen.getByRole("button", { name: "Save changes" })).not.toBeNull();
    });
    expect(mockTransaction).toHaveBeenCalledTimes(1);
    expect(mockInsert).toHaveBeenCalledTimes(1);
    expect(mockUpdate).not.toHaveBeenCalled();
    expect(getMockInsertId()).toBe(insertedId);
    expect(screen.queryByText("1 staged insert")).toBeNull();
    expect(screen.getByText("1 edit across 1 row")).not.toBeNull();

    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => {
      expect(mockTransaction).toHaveBeenCalledTimes(2);
      expect(mockTransactionWait).toHaveBeenCalledTimes(3);
      expect(mockUpdate).toHaveBeenNthCalledWith(
        1,
        expect.objectContaining({ _table: "todos" }),
        insertedId,
        expect.objectContaining({ title: "edited after ambiguous save" }),
      );
      expect(screen.queryByRole("button", { name: "Save changes" })).toBeNull();
    });
    expect(mockUpdate).toHaveBeenCalledTimes(1);
    expect(mockInsert).toHaveBeenCalledTimes(1);
    expect(getMockInsertId()).toBe(insertedId);
  });

  it("reports the Db insert error", async () => {
    mockInsert.mockImplementationOnce(() => {
      throw new Error('Insert failed: WriteError("missing required column title")');
    });
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(screen.getByRole("alert").textContent).toContain("missing required column title");
    });

    expect(screen.getByText("1 staged insert")).not.toBeNull();
  });

  it("includes an explicitly entered empty string in a staged insert", async () => {
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));
    const stagedCells = getCellsInRowContaining("staged");
    fireEvent.doubleClick(stagedCells[1] as HTMLElement);
    const titleEditor = screen.getByLabelText("Edit title");
    fireEvent.change(titleEditor, { target: { value: "temporary" } });
    fireEvent.change(titleEditor, { target: { value: "" } });
    fireEvent.blur(titleEditor);
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(mockInsert).toHaveBeenCalledWith(
        expect.objectContaining({ _table: "todos" }),
        {
          title: "",
          done: false,
        },
        { id: expect.any(String) },
      );
    });
  });

  it("queues multiple staged insert rows and inserts them from the banner", async () => {
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));
    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));

    expect(screen.getAllByText("staged")).toHaveLength(2);
    expect(screen.getByText("2 staged inserts")).not.toBeNull();

    let stagedBadges = screen.getAllByText("staged");
    const firstStagedCells = getCellsInRow(stagedBadges[0] as HTMLElement);
    fireEvent.doubleClick(firstStagedCells[1] as HTMLElement);
    const firstTitleEditor = screen.getByLabelText("Edit title");
    fireEvent.change(firstTitleEditor, { target: { value: "first todo" } });
    fireEvent.blur(firstTitleEditor);

    stagedBadges = screen.getAllByText("staged");
    const firstStagedRow = getContainingRow(stagedBadges[0] as HTMLElement);
    expect(firstStagedRow).not.toBeNull();
    fireEvent.click(
      within(firstStagedRow as HTMLElement).getByRole("checkbox", {
        name: "Toggle done for staged insert",
      }),
    );

    stagedBadges = screen.getAllByText("staged");
    let secondStagedCells = getCellsInRow(stagedBadges[1] as HTMLElement);
    fireEvent.doubleClick(secondStagedCells[1] as HTMLElement);
    const secondTitleEditor = screen.getByLabelText("Edit title");
    fireEvent.change(secondTitleEditor, { target: { value: "second todo" } });
    fireEvent.blur(secondTitleEditor);

    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(mockInsert).toHaveBeenCalledTimes(2);
      expect(mockInsert).toHaveBeenNthCalledWith(
        1,
        expect.objectContaining({ _table: "todos" }),
        {
          title: "first todo",
          done: true,
        },
        { id: expect.any(String) },
      );
      expect(mockInsert).toHaveBeenNthCalledWith(
        2,
        expect.objectContaining({ _table: "todos" }),
        {
          title: "second todo",
          done: false,
        },
        { id: expect.any(String) },
      );
      expect(mockTransactionWait).toHaveBeenCalledTimes(1);
    });
  });

  it("cancels a staged insert row", () => {
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));
    expect(screen.getByText("staged")).not.toBeNull();

    fireEvent.click(screen.getByRole("button", { name: "Cancel staged insert" }));
    expect(screen.queryByText("staged")).toBeNull();
    expect(screen.queryByText("1 staged insert")).toBeNull();
  });

  it("drops a cancellation made before a submitted insert is definitively rejected", async () => {
    let rejectSave: ((error: Error) => void) | undefined;
    mockTransactionWait.mockImplementationOnce(
      () =>
        new Promise<void>((_resolve, reject) => {
          rejectSave = reject;
        }),
    );
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(mockInsert).toHaveBeenCalledTimes(1));

    fireEvent.click(screen.getByRole("button", { name: "Cancel staged insert" }));
    expect(screen.queryByText("staged")).toBeNull();
    expect(screen.getByText("1 row will be deleted")).not.toBeNull();

    await act(async () =>
      rejectSave?.(
        new PersistedWriteRejectedError(
          "rejected-insert" as never,
          "permission_denied",
          "insert rejected by policy",
        ),
      ),
    );

    await waitFor(() => {
      expect(screen.getByRole("alert").textContent).toContain("insert rejected by policy");
      expect(screen.queryByText("staged")).toBeNull();
      expect(screen.queryByText("1 row will be deleted")).toBeNull();
    });
    expect(mockTransaction).toHaveBeenCalledTimes(1);
    expect(mockDelete).not.toHaveBeenCalled();
  });

  it("queues selected submitted staged rows for deletion after they settle", async () => {
    let resolveSave: (() => void) | undefined;
    mockTransactionWait.mockImplementationOnce(
      () =>
        new Promise<void>((resolve) => {
          resolveSave = resolve;
        }),
    );
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));
    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(mockInsert).toHaveBeenCalledTimes(2));
    const insertedIds = [getMockInsertId(0), getMockInsertId(1)];

    const stagedBadges = screen.getAllByText("staged");
    fireEvent.click(stagedBadges[0] as HTMLElement);
    fireEvent.click(stagedBadges[1] as HTMLElement, { shiftKey: true });
    fireEvent.click(screen.getByRole("button", { name: "Delete row(s)" }));
    expect(screen.queryByText("staged")).toBeNull();
    expect(screen.getByText("2 rows will be deleted")).not.toBeNull();

    await act(async () => resolveSave?.());
    await waitFor(() =>
      expect(screen.getByRole("button", { name: "Save changes" })).not.toBeNull(),
    );
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(mockDelete).toHaveBeenCalledTimes(2);
      expect(mockDelete).toHaveBeenNthCalledWith(
        1,
        expect.objectContaining({ _table: "todos" }),
        insertedIds[0],
      );
      expect(mockDelete).toHaveBeenNthCalledWith(
        2,
        expect.objectContaining({ _table: "todos" }),
        insertedIds[1],
      );
    });
  });

  it("turns a keyboard cancellation of a submitted staged row into a queued delete", async () => {
    let resolveSave: (() => void) | undefined;
    mockTransactionWait.mockImplementationOnce(
      () =>
        new Promise<void>((resolve) => {
          resolveSave = resolve;
        }),
    );
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(mockInsert).toHaveBeenCalledTimes(1));
    const insertedId = getMockInsertId();

    const stagedTitleCell = getCellsInRowContaining("staged")[1] as HTMLElement;
    fireEvent.mouseDown(stagedTitleCell);
    fireEvent.keyDown(stagedTitleCell, { key: "Delete" });
    expect(screen.queryByText("staged")).toBeNull();
    expect(screen.getByText("1 row will be deleted")).not.toBeNull();

    await act(async () => resolveSave?.());
    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));
    await waitFor(() => {
      expect(mockDelete).toHaveBeenCalledWith(
        expect.objectContaining({ _table: "todos" }),
        insertedId,
      );
    });
  });

  it("selects only the clicked row on plain cell clicks", () => {
    renderGrid();

    fireEvent.click(screen.getByRole("gridcell", { name: "row-2" }));
    expect(getContainingRow(screen.getByText("row-2"))?.className).toContain("rowSelected");
    expect(getContainingRow(screen.getByText("row-1"))?.className).not.toContain("rowSelected");

    fireEvent.click(screen.getByRole("gridcell", { name: "row-1" }));
    expect(getContainingRow(screen.getByText("row-2"))?.className).not.toContain("rowSelected");
    expect(getContainingRow(screen.getByText("row-1"))?.className).toContain("rowSelected");
  });

  it("queues a shift-click selected row range for deletion", async () => {
    renderGrid();

    fireEvent.click(screen.getByRole("gridcell", { name: "row-2" }));
    expect(getContainingRow(screen.getByText("row-2"))?.className).toContain("rowSelected");

    fireEvent.click(screen.getByRole("gridcell", { name: "row-1" }), { shiftKey: true });

    expect(getContainingRow(screen.getByText("row-2"))?.className).toContain("rowSelected");
    expect(getContainingRow(screen.getByText("row-1"))?.className).toContain("rowSelected");

    fireEvent.click(screen.getByRole("button", { name: "Delete row(s)" }));

    expect(screen.getByText("2 rows will be deleted")).not.toBeNull();

    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(mockDelete).toHaveBeenCalledTimes(2);
      expect(mockDelete).toHaveBeenNthCalledWith(
        1,
        expect.objectContaining({ _table: "todos" }),
        "row-2",
      );
      expect(mockDelete).toHaveBeenNthCalledWith(
        2,
        expect.objectContaining({ _table: "todos" }),
        "row-1",
      );
      expect(mockTransactionWait).toHaveBeenCalledTimes(1);
    });
  });

  it("prevents browser text selection when shift-click range selection starts", () => {
    renderGrid();

    fireEvent.click(screen.getByRole("gridcell", { name: "row-2" }));

    const defaultWasNotPrevented = fireEvent.mouseDown(
      screen.getByRole("gridcell", { name: "row-1" }),
      { shiftKey: true },
    );

    expect(defaultWasNotPrevented).toBe(false);
  });

  it("cancels staged insert rows included in a selected range", () => {
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));
    fireEvent.click(screen.getByRole("button", { name: "Insert row" }));

    const stagedBadges = screen.getAllByText("staged");
    fireEvent.click(stagedBadges[0] as HTMLElement);
    fireEvent.click(stagedBadges[1] as HTMLElement, { shiftKey: true });
    fireEvent.click(screen.getByRole("button", { name: "Delete row(s)" }));

    expect(screen.queryByText("staged")).toBeNull();
    expect(screen.queryByText("2 staged inserts")).toBeNull();
    expect(screen.queryByText("Queued")).toBeNull();
  });

  it("deletes a row when a queued delete is saved", async () => {
    renderGrid();

    fireEvent.click(screen.getByRole("button", { name: "Delete row-2" }));
    expect(screen.getByText("1 row will be deleted")).not.toBeNull();

    fireEvent.click(screen.getByRole("button", { name: "Save changes" }));

    await waitFor(() => {
      expect(mockDelete).toHaveBeenCalledWith(
        expect.objectContaining({ _table: "todos" }),
        "row-2",
      );
      expect(mockTransactionWait).toHaveBeenCalledWith({ tier: "local" });
    });
  });

  it("does not delete when a queued delete is undone", () => {
    renderGrid();

    const deleteButton = screen.getByRole("button", { name: "Delete row-2" });
    expect(deleteButton.getAttribute("title")).toBe("Delete row");

    fireEvent.click(deleteButton);

    const undoButton = screen.getByRole("button", { name: "Undo delete row-2" });
    expect(undoButton.getAttribute("title")).toBe("Undo");

    fireEvent.click(undoButton);

    expect(screen.queryByText("1 row will be deleted")).toBeNull();
    expect(mockDelete).not.toHaveBeenCalled();
  });
});
