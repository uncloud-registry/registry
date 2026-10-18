import { registryIdForRoute } from "../routing";
import type { Route } from "../routing";
import type { ApiClient } from "../api/client";
import type { RegistryRuntime, RegistryState } from "./registry";

export { registryIdForRoute };

export interface RegistryPollerStore {
  getState(): Pick<RegistryState, "start" | "stop" | "setHidden">;
}

export interface RegistryPollerTarget {
  addEventListener(type: string, listener: () => void): void;
  removeEventListener(type: string, listener: () => void): void;
}

export interface AttachRegistryPollerOptions {
  readonly store: RegistryPollerStore;
  readonly route: Route;
  readonly authenticated: boolean;
  readonly target: RegistryPollerTarget;
  readonly isHidden: () => boolean;
  readonly client?: ApiClient;
  readonly intervalMs?: number;
  readonly runtime?: RegistryRuntime;
}

export interface RegistryPollerHandle {
  dispose(): void;
}

/**
 * Wires the registry store's single-poller lifecycle to the mounted shell.
 *
 * An authenticated registry route starts exactly one poller and installs one
 * `visibilitychange` listener; any other route or an anonymous session stops
 * whatever poller is active. Disposing removes the listener and stops the
 * poller, so a StrictMode double-mount leaves no leaked poller, timer, or
 * listener.
 */
export function attachRegistryPoller(
  options: AttachRegistryPollerOptions,
): RegistryPollerHandle {
  const { store, route, authenticated, target, isHidden } = options;
  const registryId = registryIdForRoute(route);

  const onVisibilityChange = (): void => {
    store.getState().setHidden(isHidden());
  };
  target.addEventListener("visibilitychange", onVisibilityChange);

  if (authenticated && registryId !== null) {
    store.getState().start({
      registryId,
      client: options.client,
      intervalMs: options.intervalMs,
      runtime: options.runtime,
    });
    store.getState().setHidden(isHidden());
  } else {
    store.getState().stop();
  }

  return {
    dispose() {
      target.removeEventListener("visibilitychange", onVisibilityChange);
      store.getState().stop();
    },
  };
}
