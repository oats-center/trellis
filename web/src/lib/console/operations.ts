/**
 * Exact console operation registry.
 *
 * Every operation is keyed by the generated client method name, so page code
 * asks for the operation it is about to perform rather than naming an API
 * surface by hand. Each entry carries the generated API identity and the exact
 * API interaction.
 *
 * The registry exists so a route's primary query and each optional panel or
 * action are authorized independently. A denied optional read is never
 * dispatched, and a permitted primary read is never discarded because an
 * unrelated optional read failed.
 */

import { apis } from "../trellis-apis.ts";

import { type Authority, hasExactPermission } from "../control-panel.ts";

/** API surface families that can appear in a generated permission atom. */
export type OperationSurface = "rpc" | "feed" | "event";

/** Exact interaction required for one surface family. */
export type OperationAction = "call" | "subscribe" | "publish";

/** One exact generated API interaction. */
export type ConsoleOperation = {
  /** Generated API identity, for example `trellis.auth@v1`. */
  readonly api: string;
  /** API surface family. */
  readonly surface: OperationSurface;
  /** Exact API-local surface name, for example `Deployments.List`. */
  readonly name: string;
  /** Exact interaction. */
  readonly action: OperationAction;
};

function authRpc(name: string): ConsoleOperation {
  return {
    api: apis.auth.API.identity,
    surface: "rpc",
    name,
    action: "call",
  };
}

function eventsRpc(name: string): ConsoleOperation {
  return {
    api: apis.events.API.identity,
    surface: "rpc",
    name,
    action: "call",
  };
}

function eventsFeed(name: string): ConsoleOperation {
  return {
    api: apis.events.API.identity,
    surface: "feed",
    name,
    action: "subscribe",
  };
}

function webhooksRpc(name: string): ConsoleOperation {
  return {
    api: apis.webhooks.API.identity,
    surface: "rpc",
    name,
    action: "call",
  };
}

function healthRpc(name: string): ConsoleOperation {
  return {
    api: apis.health.API.identity,
    surface: "rpc",
    name,
    action: "call",
  };
}

function healthEvent(name: string): ConsoleOperation {
  return {
    api: apis.health.API.identity,
    surface: "event",
    name,
    action: "subscribe",
  };
}

function healthFeed(name: string): ConsoleOperation {
  return {
    api: apis.health.API.identity,
    surface: "feed",
    name,
    action: "subscribe",
  };
}

function jobsRpc(name: string): ConsoleOperation {
  return {
    api: apis.jobs.API.identity,
    surface: "rpc",
    name,
    action: "call",
  };
}

function jobsFeed(name: string): ConsoleOperation {
  return {
    api: apis.jobs.API.identity,
    surface: "feed",
    name,
    action: "subscribe",
  };
}

/**
 * Every console operation, keyed by generated client method name.
 *
 * Entries are added only for operations the console actually performs; an
 * absent operation is not implicitly permitted.
 */
export const CONSOLE_OPERATIONS = {
  // Auth: session and account self-service.
  usersPasswordChange: {
    api: apis.auth.API.identity,
    surface: "rpc",
    name: "Users.Password.Change",
    action: "call",
  },
  userIdentitiesList: {
    api: apis.auth.API.identity,
    surface: "rpc",
    name: "UserIdentities.List",
    action: "call",
  },
  userIdentitiesUnlink: {
    api: apis.auth.API.identity,
    surface: "rpc",
    name: "UserIdentities.Unlink",
    action: "call",
  },

  // Auth: deployments, participants, service instances.
  deploymentsList: authRpc("Deployments.List"),
  deploymentsGet: authRpc("Deployments.Get"),
  deploymentsCreate: authRpc("Deployments.Create"),
  deploymentsApply: authRpc("Deployments.Apply"),
  packagesPull: authRpc("Packages.Pull"),
  packageRegistriesList: authRpc("PackageRegistries.List"),
  packageRegistriesPut: authRpc("PackageRegistries.Put"),
  packageRegistriesRemove: authRpc("PackageRegistries.Remove"),
  deploymentsDisable: authRpc("Deployments.Disable"),
  webhooksUpdate: authRpc("Webhooks.Update"),
  webhooksEndpointsList: webhooksRpc("Endpoints.List"),
  webhooksAttemptsQuery: webhooksRpc("Attempts.Query"),
  webhooksAttemptsInspect: webhooksRpc("Attempts.Inspect"),
  webhooksAttemptsReverify: webhooksRpc("Attempts.Reverify"),
  deploymentsEnable: authRpc("Deployments.Enable"),
  deploymentsRemove: authRpc("Deployments.Remove"),
  serviceInstancesList: authRpc("ServiceInstances.List"),
  serviceInstancesProvision: authRpc("ServiceInstances.Provision"),
  serviceInstancesDisable: authRpc("ServiceInstances.Disable"),
  serviceInstancesEnable: authRpc("ServiceInstances.Enable"),
  serviceInstancesRemove: authRpc("ServiceInstances.Remove"),
  enrollmentSecretsIssue: authRpc("EnrollmentSecrets.Issue"),
  enrollmentSecretsList: authRpc("EnrollmentSecrets.List"),
  enrollmentSecretsUpdate: authRpc("EnrollmentSecrets.Update"),
  enrollmentSecretsRevoke: authRpc("EnrollmentSecrets.Revoke"),
  instancePolicyGet: authRpc("InstancePolicy.Get"),
  instancePolicySet: authRpc("InstancePolicy.Set"),
  serviceUpdatesList: authRpc("ServiceUpdates.List"),
  serviceUpdatesGet: authRpc("ServiceUpdates.Get"),
  serviceUpdatesDecide: authRpc("ServiceUpdates.Decide"),
  serviceClaimsCreate: authRpc("ServiceClaims.Create"),
  serviceClaimsList: authRpc("ServiceClaims.List"),
  serviceClaimsRemove: authRpc("ServiceClaims.Remove"),

  // Auth: settings services and devices declare.
  configGet: authRpc("Config.Get"),
  configSet: authRpc("Config.Set"),
  configRevisionsList: authRpc("Config.Revisions.List"),
  configRevisionsDelete: authRpc("Config.Revisions.Delete"),
  configRollback: authRpc("Config.Rollback"),
  configSecretsReveal: authRpc("Config.Secrets.Reveal"),

  // Auth: devices, authorities, reviews.
  devicesList: authRpc("Devices.List"),
  devicesProvision: authRpc("Devices.Provision"),
  devicesDisable: authRpc("Devices.Disable"),
  devicesEnable: authRpc("Devices.Enable"),
  devicesRemove: authRpc("Devices.Remove"),

  // Auth: retained allocations, independent of active deployment declarations.
  resourcesList: authRpc("Resources.List"),
  resourcesGet: authRpc("Resources.Get"),
  resourcesRemove: authRpc("Resources.Remove"),
  resourcesListEntries: authRpc("Resources.ListEntries"),
  resourcesGetEntry: authRpc("Resources.GetEntry"),

  // Auth: first-class tenants.
  tenantsList: authRpc("Tenants.List"),
  tenantsGet: authRpc("Tenants.Get"),
  tenantsCreate: authRpc("Tenants.Create"),
  tenantsUpdate: authRpc("Tenants.Update"),
  tenantsDelete: authRpc("Tenants.Delete"),

  // Auth: sessions, connections, users, identities.
  sessionsList: authRpc("Sessions.List"),
  sessionsRevoke: authRpc("Sessions.Revoke"),
  connectionsList: authRpc("Connections.List"),
  connectionsKick: authRpc("Connections.Kick"),
  usersList: authRpc("Users.List"),
  usersGet: authRpc("Users.Get"),
  usersCreate: authRpc("Users.Create"),
  usersUpdate: authRpc("Users.Update"),
  usersDelete: authRpc("Users.Delete"),
  usersFind: authRpc("Users.Find"),
  usersIdentitiesLink: authRpc("Users.Identities.Link"),
  usersIdentitiesUnlink: authRpc("Users.Identities.Unlink"),
  usersResolve: authRpc("Users.Resolve"),
  runtimeVersion: authRpc("Runtime.Version"),
  runtimeDiagnostics: authRpc("Runtime.Diagnostics"),
  auditQuery: authRpc("Audit.Query"),
  usersIdentityLinkCreate: authRpc("Users.IdentityLink.Create"),
  usersIdentityLinkProviders: authRpc("Users.IdentityLink.Providers"),
  usersPasswordResetCreate: authRpc("Users.PasswordReset.Create"),

  // Auth: grants, capability groups, capabilities, issuers.
  rolesList: authRpc("Roles.List"),
  rolesGet: authRpc("Roles.Get"),
  rolesPut: authRpc("Roles.Put"),
  rolesDelete: authRpc("Roles.Delete"),
  roleAssignmentsList: authRpc("RoleAssignments.List"),
  roleAssignmentsAssign: authRpc("RoleAssignments.Assign"),
  roleAssignmentsRevoke: authRpc("RoleAssignments.Revoke"),
  capabilityGrantsList: authRpc("CapabilityGrants.List"),
  capabilityGrantsGrant: authRpc("CapabilityGrants.Grant"),
  capabilityGrantsRevoke: authRpc("CapabilityGrants.Revoke"),
  principalsEffectiveAccess: authRpc("Principals.EffectiveAccess"),
  delegationsList: authRpc("Delegations.List"),
  delegationsRevoke: authRpc("Delegations.Revoke"),
  authorizationSessionsList: authRpc("AuthorizationSessions.List"),
  authorizationSessionsRevoke: authRpc("AuthorizationSessions.Revoke"),
  capabilitiesList: authRpc("Capabilities.List"),
  issuersRevoke: authRpc("Issuers.Revoke"),
  oAuthClientsList: authRpc("OAuthClients.List"),
  oAuthClientsGet: authRpc("OAuthClients.Get"),
  oAuthClientsPut: authRpc("OAuthClients.Put"),
  oAuthClientsSignUpUpdate: authRpc("OAuthClients.SignUp.Update"),
  oAuthClientsDisable: authRpc("OAuthClients.Disable"),
  oAuthClientsEnable: authRpc("OAuthClients.Enable"),
  oAuthClientsDelete: authRpc("OAuthClients.Delete"),
  signInSettingsGet: authRpc("SignInSettings.Get"),
  signInSettingsUpdate: authRpc("SignInSettings.Update"),
  oidcProvidersList: authRpc("OIDCProviders.List"),
  oidcProvidersPut: authRpc("OIDCProviders.Put"),
  oidcProvidersEnable: authRpc("OIDCProviders.Enable"),
  oidcProvidersDisable: authRpc("OIDCProviders.Disable"),
  oidcProvidersDelete: authRpc("OIDCProviders.Delete"),
  oidcRoleMappingsList: authRpc("OIDCRoleMappings.List"),
  oidcRoleMappingsPut: authRpc("OIDCRoleMappings.Put"),
  oidcRoleMappingsDelete: authRpc("OIDCRoleMappings.Delete"),
  portalThemesList: authRpc("PortalThemes.List"),
  portalThemesGet: authRpc("PortalThemes.Get"),
  portalThemesPut: authRpc("PortalThemes.Put"),
  portalThemesDelete: authRpc("PortalThemes.Delete"),
  httpApisReview: authRpc("HttpApis.Review"),
  httpApisList: authRpc("HttpApis.List"),
  httpApisInstall: authRpc("HttpApis.Install"),
  httpApisUpdate: authRpc("HttpApis.Update"),
  httpApisRetire: authRpc("HttpApis.Retire"),
  httpMountsApply: authRpc("HttpMounts.Apply"),
  httpMountsDisable: authRpc("HttpMounts.Disable"),
  httpKeysPreview: authRpc("HttpKeys.Preview"),
  httpKeysStage: authRpc("HttpKeys.Stage"),
  httpKeysScope: authRpc("HttpKeys.Scope"),
  httpKeysList: authRpc("HttpKeys.List"),
  httpKeysIssue: authRpc("HttpKeys.Issue"),
  httpKeysRotate: authRpc("HttpKeys.Rotate"),
  httpKeysReapprove: authRpc("HttpKeys.Reapprove"),
  httpKeysRevoke: authRpc("HttpKeys.Revoke"),
  serviceAccountsCreate: authRpc("ServiceAccounts.Create"),
  serviceAccountsSetEnabled: authRpc("ServiceAccounts.SetEnabled"),
  serviceAccountsList: authRpc("ServiceAccounts.List"),
  httpHooksCreate: authRpc("HttpHooks.Create"),
  httpHooksDisable: authRpc("HttpHooks.Disable"),
  httpHooksResume: authRpc("HttpHooks.Resume"),
  httpHooksRotate: authRpc("HttpHooks.Rotate"),
  httpHooksList: authRpc("HttpHooks.List"),
  httpHooksDeliveries: authRpc("HttpHooks.Deliveries"),
  httpHooksReplay: authRpc("HttpHooks.Replay"),
  apisList: authRpc("Apis.List"),
  apisGet: authRpc("Apis.Get"),
  apisReview: authRpc("Apis.Review"),
  apisAccept: authRpc("Apis.Accept"),
  apisForceReplace: authRpc("Apis.ForceReplace"),

  // Events: primary query, optional panels, actions, watch.
  eventsQuery: eventsRpc("Query"),
  eventsInspect: eventsRpc("Inspect"),
  eventsMetrics: eventsRpc("Metrics"),
  eventsDiagnostics: eventsRpc("Diagnostics"),
  consumersQuery: eventsRpc("Consumers.Query"),
  consumersInspect: eventsRpc("Consumers.Inspect"),
  deadLettersQuery: eventsRpc("DeadLetters.Query"),
  deadLettersInspect: eventsRpc("DeadLetters.Inspect"),
  deadLettersReplay: eventsRpc("DeadLetters.Replay"),
  deadLettersDismiss: eventsRpc("DeadLetters.Dismiss"),
  eventsWatch: eventsFeed("Watch"),

  // Health: primary query, optional panels, watch.
  healthQuery: healthRpc("Query"),
  healthSummary: healthRpc("Summary"),
  healthMetrics: healthRpc("Metrics"),
  healthStorage: healthRpc("Storage"),
  healthInspect: healthRpc("Inspect"),
  healthWatch: healthFeed("Watch"),
  healthStatusChanged: healthEvent("StatusChanged"),

  // Jobs: primary query, optional panels, actions, watch.
  jobsQuery: jobsRpc("Query"),
  jobsSummary: jobsRpc("Summary"),
  jobsListServices: jobsRpc("ListServices"),
  jobsMetrics: jobsRpc("Metrics"),
  jobsInspect: jobsRpc("Inspect"),
  jobsListDLQ: jobsRpc("ListDLQ"),
  jobsGetKey: jobsRpc("GetKey"),
  jobsCancel: jobsRpc("Cancel"),
  jobsRetry: jobsRpc("Retry"),
  jobsReplayDLQ: jobsRpc("ReplayDLQ"),
  jobsDismissDLQ: jobsRpc("DismissDLQ"),
  jobsListSchedules: jobsRpc("ListSchedules"),
  jobsInspectSchedule: jobsRpc("InspectSchedule"),
  jobsPauseSchedule: jobsRpc("PauseSchedule"),
  jobsResumeSchedule: jobsRpc("ResumeSchedule"),
  jobsTriggerSchedule: jobsRpc("TriggerSchedule"),
  jobsOverrideSchedule: jobsRpc("OverrideSchedule"),
  jobsResetSchedule: jobsRpc("ResetSchedule"),
  jobsWatch: jobsFeed("Watch"),
} as const satisfies Record<string, ConsoleOperation>;

/** Generated client method names that have a registered exact operation. */
export type ConsoleOperationName = keyof typeof CONSOLE_OPERATIONS;

/** True when `name` is a registered console operation. */
export function isConsoleOperation(name: string): name is ConsoleOperationName {
  return Object.hasOwn(CONSOLE_OPERATIONS, name);
}

/**
 * True when the current authority may perform `name`.
 *
 * The exact contract permission atom must be present. An unregistered
 * operation is never permitted.
 */
export function canPerform(authority: Authority | null, name: string): boolean {
  if (authority === null) return false;
  if (!isConsoleOperation(name)) return false;
  const operation: ConsoleOperation = CONSOLE_OPERATIONS[name];
  return hasExactPermission(authority, {
    api: operation.api,
    surface: operation.surface,
    name: operation.name,
    action: operation.action,
  });
}
