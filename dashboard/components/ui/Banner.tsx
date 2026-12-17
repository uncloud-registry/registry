import type { ReactNode } from "react";
import styles from "./Banner.module.css";

export type BannerTone = "info" | "success" | "warning" | "danger";
export function Banner({ tone, children, action }: { readonly tone: BannerTone; readonly children: ReactNode; readonly action?: ReactNode }) {
  return <div className={`${styles.banner} ${styles[tone]}`} role={tone === "danger" ? "alert" : "status"}><div>{children}</div>{action ? <div>{action}</div> : null}</div>;
}
