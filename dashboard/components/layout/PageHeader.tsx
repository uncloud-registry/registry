import type { ReactNode, Ref } from "react";
import styles from "./PageHeader.module.css";

// level 1 is the page heading (one per page, focus target); sections inside a
// page shell use level 2.
export function PageHeader({ breadcrumbs, title, actions, headingRef, level = 1 }: { readonly breadcrumbs?: ReactNode; readonly title: string; readonly actions?: ReactNode; readonly headingRef?: Ref<HTMLHeadingElement>; readonly level?: 1 | 2 }) {
  const Heading = level === 1 ? "h1" : "h2";
  return <header className={styles.header}>{breadcrumbs && <div className={styles.breadcrumbs}>{breadcrumbs}</div>}<div className={styles.row}><Heading ref={headingRef} tabIndex={level === 1 ? -1 : undefined}>{title}</Heading>{actions}</div></header>;
}
