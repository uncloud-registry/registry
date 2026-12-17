import styles from "./Stepper.module.css";

export function Stepper({ steps, current }: { readonly steps: readonly string[]; readonly current: number }) {
  return <ol className={styles.steps} aria-label="Progress">{steps.map((step, index) => <li key={step} className={`${styles.step} ${index === current ? styles.current : ""} ${index < current ? styles.complete : ""}`} aria-current={index === current ? "step" : undefined}><span className={styles.number} aria-hidden="true">{index < current ? "✓" : index + 1}</span>{step}</li>)}</ol>;
}
