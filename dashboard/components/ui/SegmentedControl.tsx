"use client";

import styles from "./SegmentedControl.module.css";

export interface Segment<T extends string> { value: T; label: string }
export function SegmentedControl<T extends string>({ options, value, onChange, label }: { readonly options: readonly Segment<T>[]; readonly value: T; readonly onChange: (value: T) => void; readonly label: string }) {
  return <div className={styles.control} role="group" aria-label={label}>{options.map(option => <button key={option.value} type="button" className={`${styles.segment} ${value === option.value ? styles.selected : ""}`} aria-pressed={value === option.value} onClick={() => onChange(option.value)}>{option.label}</button>)}</div>;
}
