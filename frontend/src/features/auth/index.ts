/** Public surface of the auth feature: sign-in, the signed-in user and what they may do. */
export { eventsTicket, type Me, meQuery, type Role } from "./api";
export { AuthGate } from "./auth-gate";
export { Can, useAllows } from "./can";
export { allows, meAllows } from "./roles";
export { SignInPage } from "./sign-in-page";
export { UserMenu } from "./user-menu";
