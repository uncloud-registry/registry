import type { LifecycleState, RepositoryMode } from "../../lib/api/types";
import { LIFECYCLE_LABELS } from "./LifecycleState";
import styles from "./Badge.module.css";

export function Badge({ state }: { readonly state: LifecycleState | RepositoryMode }) {
  const label = state === "management" ? "Management" : state === "dedicated" ? "Dedicated" : LIFECYCLE_LABELS[state];
  const tone = state === "ready" || state === "funded" ? styles.success : state === "failed" ? styles.danger : state === "awaiting_funds" || state === "buying" || state === "publishing" ? styles.warning : styles.neutral;
  return <span className={`${styles.badge} ${tone}`}>{label}</span>;
}
