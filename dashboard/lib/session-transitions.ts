let transition = Promise.resolve();

/** Serialize operations that can replace or clear the browser session cookie. */
export function serializeSessionTransition(operation: () => Promise<void>): Promise<void> {
  const result = transition.then(operation);
  transition = result.catch(() => undefined);
  return result;
}
