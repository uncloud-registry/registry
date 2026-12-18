import styles from "./Stepper.module.css";

export function Stepper({ steps, current, label = "Progress" }: { readonly steps: readonly string[]; readonly current: number; readonly label?: string }) {
  return <nav aria-label={label}><ol className={styles.steps}>{steps.map((step, index) => <li key={step} className={`${styles.step} ${index === current ? styles.current : ""} ${index < current ? styles.complete : ""}`} aria-current={index === current ? "step" : undefined}><span className={styles.number} aria-hidden="true">{index < current ? "✓" : index + 1}</span>{step}</li>)}</ol></nav>;
}
