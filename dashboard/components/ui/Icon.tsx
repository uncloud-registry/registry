import type { ReactNode } from "react";
import styles from "./Icon.module.css";

export type IconName = "copy" | "check" | "chevron" | "external" | "menu" | "alert" | "spinner";
const paths: Record<IconName, ReactNode> = {
  copy: <><rect x="8" y="8" width="11" height="11" rx="2" /><path d="M16 8V6a2 2 0 0 0-2-2H6a2 2 0 0 0-2 2v8a2 2 0 0 0 2 2h2" /></>,
  check: <path d="m5 12 5 5L20 7" />,
  chevron: <path d="m9 18 6-6-6-6" />,
  external: <><path d="M14 4h6v6M20 4l-9 9" /><path d="M19 13v6H5V5h6" /></>,
  menu: <path d="M4 6h16M4 12h16M4 18h16" />,
  alert: <><path d="m12 3 10 18H2L12 3Z" /><path d="M12 9v5M12 17h.01" /></>,
  spinner: <path d="M12 3a9 9 0 1 0 9 9" />,
};
export function Icon({ name }: { readonly name: IconName }) { return <svg className={`${styles.icon} ${name === "spinner" ? styles.spinner : ""}`} viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true" focusable="false">{paths[name]}</svg>; }
