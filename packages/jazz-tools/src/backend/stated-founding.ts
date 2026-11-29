/**
 * The namespace a guest states it founded its device account under, read
 * from its prelude's `auth` alone and taken out of the prelude: the
 * top-level `local_first_founding` is the backend's own word to the core
 * (`admitPrelude` writes it once it has checked the guest's), so a copy the
 * client put there is dropped, never passed on or read.
 *
 * @internal
 */
export function takeStatedFounding(
  prelude: Record<string, unknown>,
  auth: Record<string, unknown>,
): unknown {
  const stated = auth.local_first_founding;
  delete auth.local_first_founding;
  delete prelude.local_first_founding;
  return stated;
}
