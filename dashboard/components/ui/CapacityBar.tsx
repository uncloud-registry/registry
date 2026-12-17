import styles from "./CapacityBar.module.css";

export function CapacityBar({ used, total }: { readonly used: number; readonly total: number }) {
  const percentage = total > 0 ? Math.min(100, Math.max(0, used / total * 100)) : 0;
  return <progress className={styles.bar} aria-label="Capacity used" max={100} value={percentage} />;
}
