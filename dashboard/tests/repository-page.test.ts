// @vitest-environment jsdom
import { formatTimestamp } from "../lib/dates";
import { createElement } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { RepositoryPage } from "../components/repositories/RepositoryPage";
import { registryDetail, repositoryList } from "../lib/api/fixtures";
import type { ApiClient } from "../lib/api/client";
import type { TagPage } from "../lib/api/types";
import { act, deferred, query, render } from "./support/react";

const first: TagPage = { registryId: 42, repository: "org/app", tags: [
  { tag: "latest", digest: `sha256:${"a".repeat(64)}`, mediaType: "application/vnd.oci.image.manifest.v1+json", sizeBytes: 7000, platform: "single" },
  { tag: "multi", digest: `sha256:${"b".repeat(64)}`, mediaType: "application/vnd.oci.image.index.v1+json", sizeBytes: null, platform: "multi" },
], repoUpdatedAt: "2026-12-17T11:00:00Z", nextCursor: "multi" };
const second: TagPage = { ...first, tags: [{ ...first.tags[0], tag: "stable" }], nextCursor: null };
const repo = { ...repositoryList.repositories[0], name: "org/app" };
const values = { getRegistry: registryDetail, listRepositories: { ...repositoryList, repositories: [repo] } };
function clientFor(tags: TagPage = first, repository: typeof repo = repo): ApiClient {
  const byOperation = { ...values, listRepositories: { ...repositoryList, repositories: [repository] } };
  return { call: vi.fn(async (operation: string, options?: { query?: { cursor?: string } }) =>
    operation === "listRepositoryTags" ? options?.query?.cursor ? second : tags : byOperation[operation as keyof typeof byOperation]) } as unknown as ApiClient;
}
async function flush() { await act(async () => { await Promise.resolve(); }); }
afterEach(() => { document.body.innerHTML = ""; vi.restoreAllMocks(); });

describe("repository page", () => {
  it("loads slash-containing tags and pages with the server cursor", async () => {
    const client = clientFor();
    const view = render(createElement(RepositoryPage, { registryId: 42, repositoryName: "org/app", client }));
    await flush();
    expect(client.call).toHaveBeenCalledWith("listRepositoryTags", { pathParams: { registryId: 42, repoName: "org/app" }, query: { limit: 50 } });
    expect(view.container.querySelector("time")?.getAttribute("dateTime")).toBe(repo.lastPushAt);
    expect(view.container.textContent).toContain(formatTimestamp(repo.lastPushAt!));
    expect(view.container.textContent).toContain("7 KB");
    expect(view.container.textContent).toContain("multi");
    expect(view.container.textContent).toContain("docker pull docs.example.com/org/app:latest");
    await act(async () => { query<HTMLButtonElement>(view.container, '[data-testid="tags-load-more"]').click(); });
    await flush();
    expect(client.call).toHaveBeenCalledWith("listRepositoryTags", { pathParams: { registryId: 42, repoName: "org/app" }, query: { limit: 50, cursor: "multi" } });
    expect(view.container.textContent).toContain("stable");
    view.unmount();
  });

  it("keeps latest commands available for an empty repository", async () => {
    const client = clientFor({ ...first, tags: [], repoUpdatedAt: null, nextCursor: null }, { ...repo, tagCount: 0, lastPushAt: null });
    const view = render(createElement(RepositoryPage, { registryId: 42, repositoryName: "org/app", client }));
    await flush();
    expect(query(view.container, '[data-testid="tags-empty"]')).toBeTruthy();
    expect(view.container.textContent).toContain("0 tags");
    expect(view.container.textContent).toContain("Never");
    expect(view.container.textContent).toContain("docker pull docs.example.com/org/app:latest");
    view.unmount();
  });

  it("shows Unknown for a tagged repository without a push timestamp", async () => {
    const client = clientFor(first, { ...repo, tagCount: 2, lastPushAt: null });
    const view = render(createElement(RepositoryPage, { registryId: 42, repositoryName: "org/app", client }));
    await flush();
    expect(view.container.textContent).toContain("Last push: Unknown");
    view.unmount();
  });

  it("shows loading and a retryable error separately", async () => {
    const pending = deferred<TagPage>();
    let calls = 0;
    const client = { call: vi.fn(async (operation: string) => operation === "listRepositoryTags" ? ++calls === 1 ? pending.promise : first : values[operation as keyof typeof values]) } as unknown as ApiClient;
    const view = render(createElement(RepositoryPage, { registryId: 42, repositoryName: "org/app", client }));
    await flush();
    expect(query(view.container, '[data-testid="tags-loading"]')).toBeTruthy();
    await act(async () => { pending.reject(new Error("offline")); });
    expect(query(view.container, '[data-testid="tags-error"]')).toBeTruthy();
    await act(async () => { query<HTMLButtonElement>(view.container, '[data-testid="tags-error"] button').click(); });
    await flush();
    expect(view.container.textContent).toContain("latest");
    view.unmount();
  });

  it("copies the selected tag's pull command without making a request", async () => {
    const writeText = vi.fn(async () => {});
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText } });
    const client = clientFor();
    const view = render(createElement(RepositoryPage, { registryId: 42, repositoryName: "org/app", client }));
    await flush();
    await act(async () => { query<HTMLButtonElement>(view.container, '[data-testid="tag-copy-multi"]').click(); });
    expect(writeText).toHaveBeenCalledWith("docker pull docs.example.com/org/app:multi");
    expect(client.call).toHaveBeenCalledTimes(3);
    view.unmount();
  });
});
