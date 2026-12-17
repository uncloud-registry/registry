import styles from "./DetailList.module.css";

export function DetailList({ items }: { readonly items: readonly { label: string; value: string }[] }) {
  return <dl className={styles.list}>{items.map(item => <div className={styles.item} key={item.label}><dt>{item.label}</dt><dd>{item.value}</dd></div>)}</dl>;
}
