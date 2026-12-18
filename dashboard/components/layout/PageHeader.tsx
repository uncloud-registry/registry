import type { ReactNode, Ref } from "react";
import styles from "./PageHeader.module.css";

export function PageHeader({ breadcrumbs, title, actions, headingRef }: { readonly breadcrumbs?: ReactNode; readonly title: string; readonly actions?: ReactNode; readonly headingRef?: Ref<HTMLHeadingElement> }) {
  return <header className={styles.header}>{breadcrumbs && <div className={styles.breadcrumbs}>{breadcrumbs}</div>}<div className={styles.row}><h1 ref={headingRef} tabIndex={-1}>{title}</h1>{actions}</div></header>;
}
