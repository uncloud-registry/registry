export interface TopUpActivationLock {
  busy(): boolean;
  run(task: () => Promise<void>): Promise<boolean>;
}

export function createTopUpActivationLock(): TopUpActivationLock {
  return {
    busy: () => activationCoordinator.busy(),
    run: async (task) => (await activationCoordinator.run(task)).accepted,
  };
}
import { activationCoordinator } from "./activation-coordinator";
