export interface ActivationCoordinator {
  busy(): boolean;
  run<T>(task: () => Promise<T>): Promise<{ accepted: boolean; value?: T }>;
}

/** One synchronous boundary around the complete token/native/start sequence. */
export function createActivationCoordinator(): ActivationCoordinator {
  let active = false;
  return {
    busy: () => active,
    async run<T>(task: () => Promise<T>) {
      if (active) return { accepted: false };
      active = true;
      try {
        return { accepted: true, value: await task() };
      } finally {
        active = false;
      }
    },
  };
}

export const activationCoordinator = createActivationCoordinator();
