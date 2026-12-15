import type { CallerRuntime } from "@oatscenter/trellis";
import type { Codec } from "@oatscenter/trellis/generated";
import { apis, apps } from "../../trellis/index.js";

/** Generated native application selections used by the registered test administrator. */
export const adminParticipant: typeof apps.cli.request = apps.cli.request;

export const ADMIN_USERNAME = "admin";

export type AdminClient = CallerRuntime<typeof adminParticipant>;

function adminMethod<I, O>(
  descriptor: { input: Codec<unknown, I>; output: Codec<O, unknown> },
  call: (client: AdminClient, input: I) => Promise<O>,
) {
  return {
    input: descriptor.input,
    output: descriptor.output,
    // Dispatch erases the method's model type; the generated client validates
    // and encodes it. Decoding here would incorrectly treat bigint models as wire JSON.
    call: (client: AdminClient, value: unknown) => call(client, value as I),
  } as const;
}

/** @internal Concrete Auth RPCs available to the shared test host. */
export const adminMethods = {
  authConfigGet: adminMethod(
    apis.auth.API.actions["rpc:Config.Get"],
    (client, input) => client.configGet(input).orThrow(),
  ),
  authConfigSet: adminMethod(
    apis.auth.API.actions["rpc:Config.Set"],
    (client, input) => client.configSet(input).orThrow(),
  ),
  authConfigRevisionsList: adminMethod(
    apis.auth.API.actions["rpc:Config.Revisions.List"],
    (client, input) => client.configRevisionsList(input).orThrow(),
  ),
  authConfigRevisionsDelete: adminMethod(
    apis.auth.API.actions["rpc:Config.Revisions.Delete"],
    (client, input) => client.configRevisionsDelete(input).orThrow(),
  ),
  authConfigAppsDeclare: adminMethod(
    apis.auth.API.actions["rpc:Config.Apps.Declare"],
    (client, input) => client.configAppsDeclare(input).orThrow(),
  ),
  authConfigRollback: adminMethod(
    apis.auth.API.actions["rpc:Config.Rollback"],
    (client, input) => client.configRollback(input).orThrow(),
  ),
  authUsersList: adminMethod(
    apis.auth.API.actions["rpc:Users.List"],
    (client, input) => client.usersList(input).orThrow(),
  ),
  authUsersFind: adminMethod(
    apis.auth.API.actions["rpc:Users.Find"],
    (client, input) => client.usersFind(input).orThrow(),
  ),
  authOIDCProvidersList: adminMethod(
    apis.auth.API.actions["rpc:OIDCProviders.List"],
    (client, input) => client.oidcProvidersList(input).orThrow(),
  ),
  authOIDCProvidersPut: adminMethod(
    apis.auth.API.actions["rpc:OIDCProviders.Put"],
    (client, input) => client.oidcProvidersPut(input).orThrow(),
  ),
  authIssuersRotate: adminMethod(
    apis.auth.API.actions["rpc:Issuers.Rotate"],
    (client, input) => client.issuersRotate(input).orThrow(),
  ),
  authIssuersRevoke: adminMethod(
    apis.auth.API.actions["rpc:Issuers.Revoke"],
    (client, input) => client.issuersRevoke(input).orThrow(),
  ),
  authUsersGet: adminMethod(
    apis.auth.API.actions["rpc:Users.Get"],
    (client, input) => client.usersGet(input).orThrow(),
  ),
  authUsersUpdate: adminMethod(
    apis.auth.API.actions["rpc:Users.Update"],
    (client, input) => client.usersUpdate(input).orThrow(),
  ),
  authAuthorizationSessionsRevoke: adminMethod(
    apis.auth.API.actions["rpc:AuthorizationSessions.Revoke"],
    (client, input) => client.authorizationSessionsRevoke(input).orThrow(),
  ),
  authDevicesReviewsGet: adminMethod(
    apis.auth.API.actions["rpc:Devices.Reviews.Get"],
    (client, input) => client.devicesReviewsGet(input).orThrow(),
  ),
  authDevicesReviewsDecide: adminMethod(
    apis.auth.API.actions["rpc:Devices.Reviews.Decide"],
    (client, input) => client.devicesReviewsDecide(input).orThrow(),
  ),
  authServiceInstancesList: adminMethod(
    apis.auth.API.actions["rpc:ServiceInstances.List"],
    (client, input) => client.serviceInstancesList(input).orThrow(),
  ),
  authServiceUpdatesList: adminMethod(
    apis.auth.API.actions["rpc:ServiceUpdates.List"],
    (client, input) => client.serviceUpdatesList(input).orThrow(),
  ),
  authServiceUpdatesDecide: adminMethod(
    apis.auth.API.actions["rpc:ServiceUpdates.Decide"],
    (client, input) => client.serviceUpdatesDecide(input).orThrow(),
  ),
  authServiceClaimsCreate: adminMethod(
    apis.auth.API.actions["rpc:ServiceClaims.Create"],
    (client, input) => client.serviceClaimsCreate(input).orThrow(),
  ),
  authServiceClaimsList: adminMethod(
    apis.auth.API.actions["rpc:ServiceClaims.List"],
    (client, input) => client.serviceClaimsList(input).orThrow(),
  ),
  authServiceClaimsRemove: adminMethod(
    apis.auth.API.actions["rpc:ServiceClaims.Remove"],
    (client, input) => client.serviceClaimsRemove(input).orThrow(),
  ),
  authUsersResolve: adminMethod(
    apis.auth.API.actions["rpc:Users.Resolve"],
    (client, input) => client.usersResolve(input).orThrow(),
  ),
  authCapabilitiesList: adminMethod(
    apis.auth.API.actions["rpc:Capabilities.List"],
    (client, input) => client.capabilitiesList(input).orThrow(),
  ),
  authConnectionsList: adminMethod(
    apis.auth.API.actions["rpc:Connections.List"],
    (client, input) => client.connectionsList(input).orThrow(),
  ),
  authConnectionsKick: adminMethod(
    apis.auth.API.actions["rpc:Connections.Kick"],
    (client, input) => client.connectionsKick(input).orThrow(),
  ),
  authAuthorizationSessionsList: adminMethod(
    apis.auth.API.actions["rpc:AuthorizationSessions.List"],
    (client, input) => client.authorizationSessionsList(input).orThrow(),
  ),
  authResourcesList: adminMethod(
    apis.auth.API.actions["rpc:Resources.List"],
    (client, input) => client.resourcesList(input).orThrow(),
  ),
  authDevicesProvision: adminMethod(
    apis.auth.API.actions["rpc:Devices.Provision"],
    (client, input) => client.devicesProvision(input).orThrow(),
  ),
  authTenantsCreate: adminMethod(
    apis.auth.API.actions["rpc:Tenants.Create"],
    (client, input) => client.tenantsCreate(input).orThrow(),
  ),
  authDeploymentsCreate: adminMethod(
    apis.auth.API.actions["rpc:Deployments.Create"],
    (client, input) => client.deploymentsCreate(input).orThrow(),
  ),
  authDeploymentsGet: adminMethod(
    apis.auth.API.actions["rpc:Deployments.Get"],
    (client, input) => client.deploymentsGet(input).orThrow(),
  ),
  authDeploymentsApply: adminMethod(
    apis.auth.API.actions["rpc:Deployments.Apply"],
    (client, input) => client.deploymentsApply(input).orThrow(),
  ),
  authDeploymentsDisable: adminMethod(
    apis.auth.API.actions["rpc:Deployments.Disable"],
    (client, input) => client.deploymentsDisable(input).orThrow(),
  ),
  authDeploymentsEnable: adminMethod(
    apis.auth.API.actions["rpc:Deployments.Enable"],
    (client, input) => client.deploymentsEnable(input).orThrow(),
  ),
  authApisList: adminMethod(
    apis.auth.API.actions["rpc:Apis.List"],
    (client, input) => client.apisList(input).orThrow(),
  ),
  authApisGet: adminMethod(
    apis.auth.API.actions["rpc:Apis.Get"],
    (client, input) => client.apisGet(input).orThrow(),
  ),
  authPackagesResolve: adminMethod(
    apis.auth.API.actions["rpc:Packages.Resolve"],
    (client, input) => client.packagesResolve(input).orThrow(),
  ),
  authHttpHooksCreate: adminMethod(
    apis.auth.API.actions["rpc:HttpHooks.Create"],
    (client, input) => client.httpHooksCreate(input).orThrow(),
  ),
  authHttpHooksDisable: adminMethod(
    apis.auth.API.actions["rpc:HttpHooks.Disable"],
    (client, input) => client.httpHooksDisable(input).orThrow(),
  ),
  authHttpHooksResume: adminMethod(
    apis.auth.API.actions["rpc:HttpHooks.Resume"],
    (client, input) => client.httpHooksResume(input).orThrow(),
  ),
  authHttpHooksRotate: adminMethod(
    apis.auth.API.actions["rpc:HttpHooks.Rotate"],
    (client, input) => client.httpHooksRotate(input).orThrow(),
  ),
  authHttpHooksDeliveries: adminMethod(
    apis.auth.API.actions["rpc:HttpHooks.Deliveries"],
    (client, input) => client.httpHooksDeliveries(input).orThrow(),
  ),
  authHttpHooksList: adminMethod(
    apis.auth.API.actions["rpc:HttpHooks.List"],
    (client, input) => client.httpHooksList(input).orThrow(),
  ),
  authHttpHooksReplay: adminMethod(
    apis.auth.API.actions["rpc:HttpHooks.Replay"],
    (client, input) => client.httpHooksReplay(input).orThrow(),
  ),
  authHttpApisReview: adminMethod(
    apis.auth.API.actions["rpc:HttpApis.Review"],
    (client, input) => client.httpApisReview(input).orThrow(),
  ),
  authHttpApisList: adminMethod(
    apis.auth.API.actions["rpc:HttpApis.List"],
    (client, input) => client.httpApisList(input).orThrow(),
  ),
  authHttpApisInstall: adminMethod(
    apis.auth.API.actions["rpc:HttpApis.Install"],
    (client, input) => client.httpApisInstall(input).orThrow(),
  ),
  authHttpApisUpdate: adminMethod(
    apis.auth.API.actions["rpc:HttpApis.Update"],
    (client, input) => client.httpApisUpdate(input).orThrow(),
  ),
  authHttpApisRetire: adminMethod(
    apis.auth.API.actions["rpc:HttpApis.Retire"],
    (client, input) => client.httpApisRetire(input).orThrow(),
  ),
  authHttpMountsApply: adminMethod(
    apis.auth.API.actions["rpc:HttpMounts.Apply"],
    (client, input) => client.httpMountsApply(input).orThrow(),
  ),
  authHttpMountsDisable: adminMethod(
    apis.auth.API.actions["rpc:HttpMounts.Disable"],
    (client, input) => client.httpMountsDisable(input).orThrow(),
  ),
  authServiceAccountsCreate: adminMethod(
    apis.auth.API.actions["rpc:ServiceAccounts.Create"],
    (client, input) => client.serviceAccountsCreate(input).orThrow(),
  ),
  authServiceAccountsSetEnabled: adminMethod(
    apis.auth.API.actions["rpc:ServiceAccounts.SetEnabled"],
    (client, input) => client.serviceAccountsSetEnabled(input).orThrow(),
  ),
  authHttpKeysPreview: adminMethod(
    apis.auth.API.actions["rpc:HttpKeys.Preview"],
    (client, input) => client.httpKeysPreview(input).orThrow(),
  ),
  authHttpKeysStage: adminMethod(
    apis.auth.API.actions["rpc:HttpKeys.Stage"],
    (client, input) => client.httpKeysStage(input).orThrow(),
  ),
  authHttpKeysScope: adminMethod(
    apis.auth.API.actions["rpc:HttpKeys.Scope"],
    (client, input) => client.httpKeysScope(input).orThrow(),
  ),
  authHttpKeysIssue: adminMethod(
    apis.auth.API.actions["rpc:HttpKeys.Issue"],
    (client, input) => client.httpKeysIssue(input).orThrow(),
  ),
  authHttpKeysList: adminMethod(
    apis.auth.API.actions["rpc:HttpKeys.List"],
    (client, input) => client.httpKeysList(input).orThrow(),
  ),
  authHttpKeysRotate: adminMethod(
    apis.auth.API.actions["rpc:HttpKeys.Rotate"],
    (client, input) => client.httpKeysRotate(input).orThrow(),
  ),
  authHttpKeysRevoke: adminMethod(
    apis.auth.API.actions["rpc:HttpKeys.Revoke"],
    (client, input) => client.httpKeysRevoke(input).orThrow(),
  ),
  authApisReview: adminMethod(
    apis.auth.API.actions["rpc:Apis.Review"],
    (client, input) => client.apisReview(input).orThrow(),
  ),
  authApisAccept: adminMethod(
    apis.auth.API.actions["rpc:Apis.Accept"],
    (client, input) => client.apisAccept(input).orThrow(),
  ),
  authApisForceReplace: adminMethod(
    apis.auth.API.actions["rpc:Apis.ForceReplace"],
    (client, input) => client.apisForceReplace(input).orThrow(),
  ),
  authOAuthClientsPut: adminMethod(
    apis.auth.API.actions["rpc:OAuthClients.Put"],
    (client, input) => client.oAuthClientsPut(input).orThrow(),
  ),
  authRolesPut: adminMethod(
    apis.auth.API.actions["rpc:Roles.Put"],
    (client, input) => client.rolesPut(input).orThrow(),
  ),
  authRolesDelete: adminMethod(
    apis.auth.API.actions["rpc:Roles.Delete"],
    (client, input) => client.rolesDelete(input).orThrow(),
  ),
  authRoleAssignmentsAssign: adminMethod(
    apis.auth.API.actions["rpc:RoleAssignments.Assign"],
    (client, input) => client.roleAssignmentsAssign(input).orThrow(),
  ),
  authCapabilityGrantsGrant: adminMethod(
    apis.auth.API.actions["rpc:CapabilityGrants.Grant"],
    (client, input) => client.capabilityGrantsGrant(input).orThrow(),
  ),
  authCapabilityGrantsList: adminMethod(
    apis.auth.API.actions["rpc:CapabilityGrants.List"],
    (client, input) => client.capabilityGrantsList(input).orThrow(),
  ),
  authCapabilityGrantsRevoke: adminMethod(
    apis.auth.API.actions["rpc:CapabilityGrants.Revoke"],
    (client, input) => client.capabilityGrantsRevoke(input).orThrow(),
  ),
  authServiceInstancesProvision: adminMethod(
    apis.auth.API.actions["rpc:ServiceInstances.Provision"],
    (client, input) => client.serviceInstancesProvision(input).orThrow(),
  ),
  authUsersCreate: adminMethod(
    apis.auth.API.actions["rpc:Users.Create"],
    (client, input) => client.usersCreate(input).orThrow(),
  ),
  authUsersPasswordResetCreate: adminMethod(
    apis.auth.API.actions["rpc:Users.PasswordReset.Create"],
    (client, input) => client.usersPasswordResetCreate(input).orThrow(),
  ),
  authUsersIdentitiesLink: adminMethod(
    apis.auth.API.actions["rpc:Users.Identities.Link"],
    (client, input) => client.usersIdentitiesLink(input).orThrow(),
  ),
  authOIDCRoleMappingsPut: adminMethod(
    apis.auth.API.actions["rpc:OIDCRoleMappings.Put"],
    (client, input) => client.oidcRoleMappingsPut(input).orThrow(),
  ),
  authPrincipalsEffectiveAccess: adminMethod(
    apis.auth.API.actions["rpc:Principals.EffectiveAccess"],
    (client, input) => client.principalsEffectiveAccess(input).orThrow(),
  ),
  authServiceInstancesDisable: adminMethod(
    apis.auth.API.actions["rpc:ServiceInstances.Disable"],
    (client, input) => client.serviceInstancesDisable(input).orThrow(),
  ),
  authServiceInstancesRemove: adminMethod(
    apis.auth.API.actions["rpc:ServiceInstances.Remove"],
    (client, input) => client.serviceInstancesRemove(input).orThrow(),
  ),
  authEnrollmentSecretsIssue: adminMethod(
    apis.auth.API.actions["rpc:EnrollmentSecrets.Issue"],
    (client, input) => client.enrollmentSecretsIssue(input).orThrow(),
  ),
  authEnrollmentSecretsList: adminMethod(
    apis.auth.API.actions["rpc:EnrollmentSecrets.List"],
    (client, input) => client.enrollmentSecretsList(input).orThrow(),
  ),
  authEnrollmentSecretsUpdate: adminMethod(
    apis.auth.API.actions["rpc:EnrollmentSecrets.Update"],
    (client, input) => client.enrollmentSecretsUpdate(input).orThrow(),
  ),
  authEnrollmentSecretsRevoke: adminMethod(
    apis.auth.API.actions["rpc:EnrollmentSecrets.Revoke"],
    (client, input) => client.enrollmentSecretsRevoke(input).orThrow(),
  ),
  authInstancePolicyGet: adminMethod(
    apis.auth.API.actions["rpc:InstancePolicy.Get"],
    (client, input) => client.instancePolicyGet(input).orThrow(),
  ),
  authInstancePolicySet: adminMethod(
    apis.auth.API.actions["rpc:InstancePolicy.Set"],
    (client, input) => client.instancePolicySet(input).orThrow(),
  ),
  authSessionsList: adminMethod(
    apis.auth.API.actions["rpc:Sessions.List"],
    (client, input) => client.sessionsList(input).orThrow(),
  ),
  authSessionsRevoke: adminMethod(
    apis.auth.API.actions["rpc:Sessions.Revoke"],
    (client, input) => client.sessionsRevoke(input).orThrow(),
  ),
  eventsConsumersQuery: adminMethod(
    apis.events.API.actions["rpc:Consumers.Query"],
    (client, input) => client.consumersQuery(input).orThrow(),
  ),
  eventsDeadLettersQuery: adminMethod(
    apis.events.API.actions["rpc:DeadLetters.Query"],
    (client, input) => client.deadLettersQuery(input).orThrow(),
  ),
  eventsDeadLettersInspect: adminMethod(
    apis.events.API.actions["rpc:DeadLetters.Inspect"],
    (client, input) => client.deadLettersInspect(input).orThrow(),
  ),
  eventsDeadLettersReplay: adminMethod(
    apis.events.API.actions["rpc:DeadLetters.Replay"],
    (client, input) => client.deadLettersReplay(input).orThrow(),
  ),
  authWebhooksUpdate: adminMethod(
    apis.auth.API.actions["rpc:Webhooks.Update"],
    (client, input) => client.webhooksUpdate(input).orThrow(),
  ),
  webhooksEndpointsList: adminMethod(
    apis.webhooks.API.actions["rpc:Endpoints.List"],
    (client, input) => client.endpointsList(input).orThrow(),
  ),
  webhooksAttemptsQuery: adminMethod(
    apis.webhooks.API.actions["rpc:Attempts.Query"],
    (client, input) => client.attemptsQuery(input).orThrow(),
  ),
  webhooksAttemptsInspect: adminMethod(
    apis.webhooks.API.actions["rpc:Attempts.Inspect"],
    (client, input) => client.attemptsInspect(input).orThrow(),
  ),
  webhooksAttemptsReverify: adminMethod(
    apis.webhooks.API.actions["rpc:Attempts.Reverify"],
    (client, input) => client.attemptsReverify(input).orThrow(),
  ),
} as const;

export type AdminRpc = {
  [M in keyof typeof adminMethods]: {
    input: ReturnType<(typeof adminMethods)[M]["input"]["decode"]>;
    output: ReturnType<(typeof adminMethods)[M]["output"]["decode"]>;
  };
};

export type AdminRpcInput<M extends TrellisTestAdminRpcMethod> =
  AdminRpc[M]["input"];

export type TrellisTestAdminRpcMethod = keyof typeof adminMethods;
