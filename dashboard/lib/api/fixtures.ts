import chainJson from "../../../api/fixtures/chain.json" with { type: "json" };
import errorsJson from "../../../api/fixtures/errors.json" with { type: "json" };
import membersInvitesJson from "../../../api/fixtures/members-invites.json" with { type: "json" };
import quoteJson from "../../../api/fixtures/quote.json" with { type: "json" };
import registriesJson from "../../../api/fixtures/registries.json" with { type: "json" };
import registryNamingJson from "../../../api/fixtures/registry-naming.json" with { type: "json" };
import registryLifecycleJson from "../../../api/fixtures/registry-lifecycle.json" with { type: "json" };
import repositoriesJson from "../../../api/fixtures/repositories.json" with { type: "json" };
import sessionJson from "../../../api/fixtures/session-authenticated.json" with { type: "json" };
import stampsJson from "../../../api/fixtures/stamps.json" with { type: "json" };
import { parseSchema } from "./types";
import type { ErrorEnvelope } from "./types";

export const authenticatedSession = parseSchema("Session", sessionJson.authenticatedSession);
export const sessionUser = parseSchema("User", sessionJson.sessionUser);

export const mainnetChain = parseSchema("Chain", chainJson.mainnetChain);
export const sepoliaChain = parseSchema("Chain", chainJson.sepoliaChain);

export const registrySummary = parseSchema(
  "RegistrySummary",
  registriesJson.registrySummary,
);
export const registryDetail = parseSchema("RegistryDetail", registriesJson.registryDetail);
export const registryList = parseSchema("RegistryList", registriesJson.registryList);
export const registryNamingWithEns = parseSchema("RegistryNaming", registryNamingJson.withEns);
export const registryNamingWithoutEns = parseSchema("RegistryNaming", registryNamingJson.withoutEns);

export const registryQuote = parseSchema("RegistryQuote", quoteJson.registryQuote);
export const topUpQuote = parseSchema("TopUpQuote", quoteJson.topUpQuote);

export const retryResult = parseSchema(
  "RegistryRetryResult",
  registryLifecycleJson.retryResult,
);

export const stampList = parseSchema("StampList", stampsJson.stampList);
export const topUpOperation = parseSchema("Operation", stampsJson.topUpOperation);

export const repositoryList = parseSchema(
  "RepositoryList",
  repositoriesJson.repositoryList,
);
export const tagPage = parseSchema("TagPage", repositoriesJson.tagPage);
export const dedicatedRepository = parseSchema(
  "Repository",
  repositoriesJson.dedicatedRepository,
);
export const managementRepository = parseSchema(
  "Repository",
  repositoriesJson.managementRepository,
);

export const memberList = parseSchema("MemberList", membersInvitesJson.memberList);
export const pendingInviteList = parseSchema("PendingInviteList", membersInvitesJson.pendingInviteList);
export const adminMember = parseSchema("Member", membersInvitesJson.adminMember);
export const sentInvite = parseSchema("InviteSent", membersInvitesJson.sentInvite);
export const failedInvite = parseSchema("InviteFailed", membersInvitesJson.failedInvite);
export const manualInvite = parseSchema("InviteManual", membersInvitesJson.manualInvite);
export const inviteAcceptResult = parseSchema(
  "InviteAcceptResult",
  membersInvitesJson.inviteAcceptResult,
);

export const errorFixtures: Record<string, ErrorEnvelope> = Object.fromEntries(
  Object.entries(errorsJson).map(([name, envelope]) => [
    name,
    parseSchema("ErrorEnvelope", envelope),
  ]),
);
