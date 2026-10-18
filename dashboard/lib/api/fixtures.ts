import chainJson from "../../../api/fixtures/chain.json";
import errorsJson from "../../../api/fixtures/errors.json";
import membersInvitesJson from "../../../api/fixtures/members-invites.json";
import quoteJson from "../../../api/fixtures/quote.json";
import registriesJson from "../../../api/fixtures/registries.json";
import registryLifecycleJson from "../../../api/fixtures/registry-lifecycle.json";
import repositoriesJson from "../../../api/fixtures/repositories.json";
import sessionJson from "../../../api/fixtures/session-authenticated.json";
import stampsJson from "../../../api/fixtures/stamps.json";
import type {
  Chain,
  ErrorEnvelope,
  InviteAcceptResult,
  InviteSent,
  Member,
  MemberList,
  Operation,
  RegistryDetail,
  RegistryList,
  RegistryQuote,
  RegistryRetryResult,
  RegistrySummary,
  Repository,
  RepositoryList,
  Session,
  StampList,
  TopUpQuote,
} from "./types";

export const authenticatedSession = sessionJson.authenticatedSession as Session;
export const sessionUser = sessionJson.sessionUser;

export const mainnetChain = chainJson.mainnetChain as Chain;
export const sepoliaChain = chainJson.sepoliaChain as Chain;

export const registrySummary = registriesJson.registrySummary as RegistrySummary;
export const registryDetail = registriesJson.registryDetail as RegistryDetail;
export const registryList = registriesJson.registryList as RegistryList;

export const registryQuote = quoteJson.registryQuote as RegistryQuote;
export const topUpQuote = quoteJson.topUpQuote as TopUpQuote;

export const retryResult = registryLifecycleJson.retryResult as RegistryRetryResult;

export const stampList = stampsJson.stampList as StampList;
export const topUpOperation = stampsJson.topUpOperation as Operation;

export const repositoryList = repositoriesJson.repositoryList as RepositoryList;
export const dedicatedRepository = repositoriesJson.dedicatedRepository as Repository;

export const memberList = membersInvitesJson.memberList as MemberList;
export const adminMember = membersInvitesJson.adminMember as Member;
export const sentInvite = membersInvitesJson.sentInvite as InviteSent;
export const inviteAcceptResult =
  membersInvitesJson.inviteAcceptResult as InviteAcceptResult;

export const errorFixtures = errorsJson as Record<string, ErrorEnvelope>;
