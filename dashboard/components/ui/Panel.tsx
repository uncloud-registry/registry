import type { ComponentPropsWithoutRef } from "react";
import styles from "./Panel.module.css";

export function Panel({ children, className, ...sectionProps }: ComponentPropsWithoutRef<"section">) {
  return <section {...sectionProps} className={[styles.panel, className].filter(Boolean).join(" ")}>{children}</section>;
}
