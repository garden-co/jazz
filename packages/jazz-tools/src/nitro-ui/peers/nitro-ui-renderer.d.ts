// What jazz-tools/nitro-ui uses of NitroUI's renderer. tsconfig.json maps the
// package here: it is an optional peer that NitroUI apps install, and it ships
// TypeScript sources written for NitroUI's bundler, not for jazz-tools'
// NodeNext build.
import type { ReactNode } from "react";

export interface TapGestureRecognizer {
  onTap?: () => void;
}
export const TapGestureRecognizer: { new (): TapGestureRecognizer };
export function View(props: { layout?: Record<string, unknown>; children?: ReactNode }): ReactNode;
export function Text(props: {
  layout?: Record<string, unknown>;
  gestureRecognizers?: TapGestureRecognizer[];
  children?: ReactNode;
}): ReactNode;
